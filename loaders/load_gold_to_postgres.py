"""Loads Gold Delta tables from MinIO into PostgreSQL (rideshare_db, schema gold).

What goes into PostgreSQL:
  - Always   : all 5 dimensions (with primary keys) and all 3 BI marts
  - Optional : --fact-months 2024-11  (a slice of fact_trips; full history stays in Delta)
               --obt-months  2024-11  (optional slice of obt_trips)

Reads Delta tables directly via PyArrow (using deltalake if installed, or a built-in
_delta_log reader) and streams batches into PostgreSQL using fast COPY FROM STDIN.
"""
from __future__ import annotations
import argparse
import io
import json
import sys
import time
from pathlib import Path
from deltalake import DeltaTable

import psycopg2
import pyarrow.fs as pafs
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.dataset as ds
import pyarrow.parquet as pq

sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.config import (
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_SECURE,
    PG_DB,
    PG_HOST,
    PG_PASSWORD,
    PG_PORT,
    PG_USER,
)
from src.storage import get_fs

DIMS = {
    "dim_zone": "zone_id",
    "dim_company": "company_key",
    "dim_date": "date_key",
    "dim_rider": "rider_id",
    "dim_driver": "driver_sk",
}

MARTS = [
    "mart_daily_zone_revenue",
    "mart_driver_monthly",
    "mart_rider_segment_monthly",
]

FACT_FOREIGN_KEYS = [
    ("fk_fact_date", "date_key", "dim_date", "date_key"),
    ("fk_fact_company", "company_key", "dim_company", "company_key"),
    ("fk_fact_pu_zone", "pu_zone_id", "dim_zone", "zone_id"),
    ("fk_fact_do_zone", "do_zone_id", "dim_zone", "zone_id"),
    ("fk_fact_rider", "rider_id", "dim_rider", "rider_id"),
    ("fk_fact_driver", "driver_sk", "dim_driver", "driver_sk"),
]


def parse_csv_list(raw_value: str | None) -> list[str] | None:
    """Splits a comma-separated string into a clean list of non-empty items."""
    if not raw_value:
        return None
    items = []
    for part in raw_value.split(","):
        cleaned = part.strip()
        if cleaned:
            items.append(cleaned)
    if not items:
        return None
    return items


def pg_type(arrow_type: pa.DataType) -> str:
    """Maps a PyArrow data type to its corresponding PostgreSQL column type."""
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_int8(arrow_type) or pa.types.is_int16(arrow_type):
        return "SMALLINT"
    if pa.types.is_int32(arrow_type):
        return "INTEGER"
    if pa.types.is_integer(arrow_type):
        return "BIGINT"
    if pa.types.is_floating(arrow_type):
        return "DOUBLE PRECISION"
    if pa.types.is_decimal(arrow_type):
        return f"NUMERIC({arrow_type.precision},{arrow_type.scale})"
    if pa.types.is_date(arrow_type):
        return "DATE"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMP"
    return "TEXT"


def strip_timezone(schema: pa.Schema) -> pa.Schema:
    """Normalizes timestamp columns to timezone-naive TIMESTAMP for clean Postgres COPY."""
    fields = []
    for field in schema:
        if pa.types.is_timestamp(field.type):
            fields.append(pa.field(field.name, pa.timestamp(field.type.unit)))
        else:
            fields.append(field)
    return pa.schema(fields)


def resolve_delta_active_files(fs, table_root: str, months: list[str] | None) -> list[str]:
    """Resolves active Parquet file paths from a Delta table's _delta_log."""
    log_dir = f"{table_root}/_delta_log"
    active: dict[str, dict] = {}
    start_version = 0

    checkpoint_meta_path = f"{log_dir}/_last_checkpoint"
    try:
        with fs.open_input_file(checkpoint_meta_path) as f:
            meta = json.loads(f.read().decode("utf-8"))
        ckpt_ver = int(meta["version"])
        ckpt_file = f"{log_dir}/{ckpt_ver:020d}.checkpoint.parquet"
        with fs.open_input_file(ckpt_file) as f:
            ckpt_tbl = pq.read_table(f, columns=["add", "remove"])
        for row in ckpt_tbl.to_pylist():
            add_info = row.get("add")
            if add_info and add_info.get("path"):
                active[add_info["path"]] = add_info.get("partitionValues") or {}
            rem_info = row.get("remove")
            if rem_info and rem_info.get("path"):
                active.pop(rem_info["path"], None)
        start_version = ckpt_ver + 1
    except FileNotFoundError:
        pass


    infos = fs.get_file_info(pafs.FileSelector(log_dir, recursive=False))
    commit_files = []
    for info in infos:
        name = Path(info.path).name
        if name.endswith(".json") and name[:20].isdigit():
            ver = int(name[:20])
            if ver >= start_version:
                commit_files.append((ver, info.path))
    commit_files.sort(key=lambda item: item[0])

    for _, commit_path in commit_files:
        with fs.open_input_file(commit_path) as f:
            text = f.read().decode("utf-8")
        for line in text.splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            if "add" in entry and entry["add"].get("path"):
                add_info = entry["add"]
                active[add_info["path"]] = add_info.get("partitionValues") or {}
            elif "remove" in entry and entry["remove"].get("path"):
                active.pop(entry["remove"]["path"], None)

    resolved_paths = []
    for rel_path, part_vals in sorted(active.items()):
        if months is not None:
            ym = part_vals.get("year_month")
            if ym not in months:
                continue
        resolved_paths.append(f"{table_root}/{rel_path}")
    return resolved_paths


def open_delta_dataset(gold_uri: str, table_name: str, months: list[str] | None) -> ds.Dataset:
    """Opens a Gold Delta table as a PyArrow Dataset, filtered by year_month if provided."""
    clean_uri = gold_uri.replace("s3a://", "s3://").rstrip("/")

    try:
        storage_opts = {}
        if clean_uri.startswith("s3://"):
            if MINIO_ENDPOINT.startswith("http"):
                endpoint_url = MINIO_ENDPOINT
            elif MINIO_SECURE:
                endpoint_url = f"https://{MINIO_ENDPOINT}"
            else:
                endpoint_url = f"http://{MINIO_ENDPOINT}"

            if endpoint_url.startswith("http://"):
                allow_http = "true"
            else:
                allow_http = "false"

            storage_opts = {
                "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
                "AWS_ENDPOINT_URL": endpoint_url,
                "AWS_REGION": "us-east-1",
                "AWS_ALLOW_HTTP": allow_http,
            }
        dt = DeltaTable(f"{clean_uri}/{table_name}", storage_options=storage_opts or None)
        # Decode Spark INT96 timestamps as microseconds so SCD2 9999-12-31 does not overflow ns
        read_opts = ds.ParquetReadOptions(coerce_int96_timestamp_unit="us")
        return dt.to_pyarrow_dataset(parquet_read_options=read_opts)
    except ImportError:
        fs, root = get_fs(clean_uri)
        table_root = f"{root}/{table_name}"
        active_files = resolve_delta_active_files(fs, table_root, months)
        if not active_files:
            raise FileNotFoundError(f"No active Delta parquet files found at {clean_uri}/{table_name}")
        return ds.dataset(active_files, filesystem=fs, format="parquet", partitioning="hive")


def build_month_filter(months: list[str] | None):
    """Builds a PyArrow filter expression for year_month when months are specified."""
    if not months:
        return None
    return ds.field("year_month").isin(months)


def load_table(
    cur,
    schema: str,
    table_name: str,
    dataset: ds.Dataset,
    row_filter,
    batch_rows: int,
    pk_col: str | None,
) -> tuple[int, int]:
    """Drops, creates, and COPY-streams a Delta table into PostgreSQL."""
    target_schema = strip_timezone(dataset.schema)
    col_defs = []
    for field in target_schema:
        col_defs.append(f'"{field.name}" {pg_type(field.type)}')
    ddl_cols = ", ".join(col_defs)

    cur.execute(f'DROP TABLE IF EXISTS {schema}."{table_name}" CASCADE')
    cur.execute(f'CREATE TABLE {schema}."{table_name}" ({ddl_cols})')

    copied = 0
    scanner = dataset.scanner(filter=row_filter, batch_size=batch_rows)
    for batch in scanner.to_batches():
        buf = io.BytesIO()
        arrow_tbl = pa.Table.from_batches([batch]).cast(target_schema)
        pacsv.write_csv(arrow_tbl, buf, pacsv.WriteOptions(include_header=False))
        buf.seek(0)
        cur.copy_expert(f'COPY {schema}."{table_name}" FROM STDIN WITH (FORMAT csv)', buf)
        copied += batch.num_rows

    if pk_col:
        cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD PRIMARY KEY ("{pk_col}")')
    cur.execute(f'ANALYZE {schema}."{table_name}"')

    src_rows = dataset.count_rows(filter=row_filter)
    return src_rows, copied


def attach_fact_foreign_keys(cur, schema: str) -> None:
    """Adds NOT VALID foreign keys from fact_trips to dim_* for DBeaver ERD visualization."""
    for fk_name, fact_col, dim_tbl, dim_col in FACT_FOREIGN_KEYS:
        cur.execute(
            f'ALTER TABLE {schema}."fact_trips" '
            f'ADD CONSTRAINT {fk_name} FOREIGN KEY ("{fact_col}") '
            f'REFERENCES {schema}."{dim_tbl}" ("{dim_col}") NOT VALID'
        )
    print(f"  [OK] Attached {len(FACT_FOREIGN_KEYS)} Star Schema foreign keys on {schema}.fact_trips")


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for Gold URI, Postgres target, and fact/OBT month slices."""
    parser = argparse.ArgumentParser(description="Load Gold Delta tables into PostgreSQL")
    parser.add_argument("--gold", default="s3://gold-test", help="Gold bucket URI (e.g. s3://gold-test)")
    parser.add_argument("--pg-db", default=PG_DB, help="Target PostgreSQL database name")
    parser.add_argument("--schema", default="gold", help="Target PostgreSQL schema")
    parser.add_argument("--fact-months", default="", help="Comma-separated year_months of fact_trips to load")
    parser.add_argument("--obt-months", default="", help="Comma-separated year_months of obt_trips to load")
    parser.add_argument("--batch-rows", type=int, default=200_000, help="Batch size for COPY streaming")
    parser.add_argument("--skip-fks", action="store_true", help="Skip adding Star Schema FK constraints on fact_trips")
    parser.add_argument("--dry-run", action="store_true", help="Count source rows without touching Postgres")
    return parser.parse_args()


def main() -> None:
    """Entrypoint: inspects Gold Delta sources, streams into Postgres, and verifies row counts."""
    args = parse_args()
    fact_months = parse_csv_list(args.fact_months)
    obt_months = parse_csv_list(args.obt_months)

    plan: list[tuple[str, str | None, list[str] | None]] = []
    for dim_name, pk_col in DIMS.items():
        plan.append((dim_name, pk_col, None))
    for mart_name in MARTS:
        plan.append((mart_name, None, None))
    if fact_months:
        plan.append(("fact_trips", "trip_id", fact_months))
    if obt_months:
        plan.append(("obt_trips", "trip_id", obt_months))

    datasets: dict[str, ds.Dataset] = {}
    for table_name, _, months in plan:
        datasets[table_name] = open_delta_dataset(args.gold, table_name, months)

    if args.dry_run:
        print("=== DRY RUN (Gold -> PostgreSQL) ===")
        for table_name, _, months in plan:
            cnt = datasets[table_name].count_rows(filter=build_month_filter(months))
            print(f"  {table_name}: {cnt:,} rows (months={months})")
        return

    print(f"\n[INFO] Loading Gold Delta ({args.gold}) -> PostgreSQL ({args.pg_db}.{args.schema})...")
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=args.pg_db,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    failed_tables: list[str] = []

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {args.schema}")

        for table_name, pk_col, months in plan:
            t0 = time.perf_counter()
            flt = build_month_filter(months)
            with conn:
                with conn.cursor() as cur:
                    src_rows, copied = load_table(
                        cur,
                        args.schema,
                        table_name,
                        datasets[table_name],
                        flt,
                        args.batch_rows,
                        pk_col,
                    )
                    cur.execute(
                        f'SELECT count(*), pg_size_pretty(pg_total_relation_size(\'{args.schema}."{table_name}"\')) '
                        f'FROM {args.schema}."{table_name}"'
                    )
                    pg_rows, pg_size = cur.fetchone()
            ok = (pg_rows == src_rows) and (copied == src_rows)
            if ok:
                status = "OK  "
            else:
                status = "FAIL"
                failed_tables.append(table_name)
            elapsed = time.perf_counter() - t0
            print(
                f"  [{status}] {args.schema}.{table_name}: {pg_rows:,} rows (src={src_rows:,}), {pg_size}, {elapsed:.1f}s",
                flush=True,
            )

        if fact_months and (not args.skip_fks):
            with conn:
                with conn.cursor() as cur:
                    attach_fact_foreign_keys(cur, args.schema)
    finally:
        conn.close()

    if failed_tables:
        print(f"\n[ERROR] Row-count mismatch on: {failed_tables}")
        sys.exit(1)
    print("\n[SUCCESS] Gold -> PostgreSQL load completed!")


if __name__ == "__main__":
    main()
