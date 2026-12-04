"""PostgreSQL Indexing Benchmark: Before vs. After CREATE INDEX on Gold tables.

Runs selective queries and a full-table control query on rideshare_db (gold schema)
using EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) before and after creating B-Tree indexes,
and writes a Markdown + JSON comparison report.
"""
from __future__ import annotations
import argparse
import json
import os
import statistics
import sys
import time
from pathlib import Path

import psycopg2

sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.config import PG_DB, PG_HOST, PG_PASSWORD, PG_PORT, PG_USER

# Each entry: (label, SQL template, index_name or None, CREATE INDEX template or None)
QUERIES = [
    (
        "Q1 driver lookup (fact)",
        "SELECT COUNT(*), SUM(total_rider_fare) FROM {s}.fact_trips WHERE driver_id = %(driver)s",
        "idx_bench_fact_driver",
        "CREATE INDEX idx_bench_fact_driver ON {s}.fact_trips (driver_id)",
    ),
    (
        "Q2 Map-App route + hour (fact)",
        (
            "SELECT COUNT(*), AVG(request_to_pickup_sec), AVG(trip_time), AVG(total_rider_fare) "
            "FROM {s}.fact_trips "
            "WHERE pu_zone_id = %(pu_zone)s AND do_zone_id = %(do_zone)s AND pickup_hour = %(hour)s"
        ),
        "idx_bench_fact_route_hour",
        "CREATE INDEX idx_bench_fact_route_hour ON {s}.fact_trips (pu_zone_id, do_zone_id, pickup_hour)",
    ),
    (
        "Q3 zone + 1-day window (fact)",
        (
            "SELECT COUNT(*), AVG(trip_miles) "
            "FROM {s}.fact_trips "
            "WHERE pu_zone_id = %(pu_zone)s AND pickup_datetime >= %(t0)s AND pickup_datetime < %(t1)s"
        ),
        "idx_bench_fact_zone_time",
        "CREATE INDEX idx_bench_fact_zone_time ON {s}.fact_trips (pu_zone_id, pickup_datetime)",
    ),
    (
        "Q4 driver lookup (mart)",
        "SELECT * FROM {s}.mart_driver_monthly WHERE driver_id = %(driver)s",
        "idx_bench_mart_driver",
        "CREATE INDEX idx_bench_mart_driver ON {s}.mart_driver_monthly (driver_id)",
    ),
    (
        "Q5 CONTROL: full-table agg (fact)",
        "SELECT pu_zone_id, COUNT(*), SUM(total_rider_fare) FROM {s}.fact_trips GROUP BY pu_zone_id",
        None,
        None,
    ),
]


def collect_node_types(plan_node: dict) -> list[str]:
    """Recursively collects PostgreSQL plan node types from an EXPLAIN JSON tree."""
    types = [plan_node["Node Type"]]
    for child in plan_node.get("Plans", []):
        types.extend(collect_node_types(child))
    return types


def pick_primary_scan(node_types: list[str]) -> str:
    """Returns the most specific scan type present in the query plan."""
    for candidate in ("Index Only Scan", "Index Scan", "Bitmap Heap Scan", "Seq Scan"):
        if candidate in node_types:
            return candidate
    return node_types[0]


def run_explain(cur, sql: str, params: dict) -> dict:
    """Executes EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) and returns time, scan, and buffers."""
    cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params)
    raw_root = cur.fetchone()[0]
    if isinstance(raw_root, list):
        root = raw_root[0]
    else:
        root = json.loads(raw_root)[0]
    plan = root["Plan"]
    buffers = plan.get("Shared Hit Blocks", 0) + plan.get("Shared Read Blocks", 0)
    nodes = collect_node_types(plan)
    return {
        "ms": root["Execution Time"],
        "scan": pick_primary_scan(nodes),
        "buffers": buffers,
    }


def measure_queries(cur, schema: str, params: dict, runs: int) -> dict[str, dict]:
    """Runs N measured EXPLAIN runs per query (printing live) and reports median latency."""
    results: dict[str, dict] = {}
    for label, sql_tmpl, _, _ in QUERIES:
        sql = sql_tmpl.format(s=schema)
        samples = []
        for _ in range(runs):
            samples.append(run_explain(cur, sql, params))

        timings = []
        for item in samples:
            timings.append(item["ms"])

        median_ms = statistics.median(timings)
        scan = samples[-1]["scan"]
        buffers = samples[-1]["buffers"]
        results[label] = {
            "ms": median_ms,
            "scan": scan,
            "buffers": buffers,
        }
        print(f"    -> {label}: {scan} | {median_ms:.2f} ms | buffers={buffers:,}", flush=True)
    return results


def fetch_sample_params(cur, schema: str) -> dict:
    """Selects real representative filter parameters from the loaded fact_trips slice."""
    cur.execute(
        f"SELECT driver_id FROM (SELECT driver_id, COUNT(*) AS cnt FROM {schema}.fact_trips "
        f"GROUP BY driver_id) s ORDER BY cnt DESC OFFSET 50 LIMIT 1"
    )
    driver_id = cur.fetchone()[0]

    cur.execute(
        f"SELECT pu_zone_id, do_zone_id, pickup_hour "
        f"FROM {schema}.fact_trips "
        f"GROUP BY pu_zone_id, do_zone_id, pickup_hour "
        f"ORDER BY COUNT(*) DESC OFFSET 10 LIMIT 1"
    )
    pu_zone, do_zone, pickup_hour = cur.fetchone()

    cur.execute(
        f"SELECT date_trunc('day', MIN(pickup_datetime)) + interval '10 days', "
        f"date_trunc('day', MIN(pickup_datetime)) + interval '11 days' "
        f"FROM {schema}.fact_trips"
    )
    t0, t1 = cur.fetchone()

    return {
        "driver": driver_id,
        "pu_zone": pu_zone,
        "do_zone": do_zone,
        "hour": pickup_hour,
        "t0": t0,
        "t1": t1,
    }


def format_speedup(before_ms: float, after_ms: float) -> str:
    """Formats speedup ratio safely without dividing by sub-noise timings."""
    if after_ms < 0.05:
        return "after < 0.05 ms"
    ratio = before_ms / after_ms
    return f"{ratio:.1f}x"


def parse_args() -> argparse.Namespace:
    """Parses CLI arguments for database target, repeat count, and output report path."""
    parser = argparse.ArgumentParser(description="PostgreSQL B-Tree Indexing Benchmark")
    parser.add_argument("--pg-db", default=PG_DB, help="PostgreSQL database name")
    parser.add_argument("--schema", default="gold", help="PostgreSQL schema containing Gold tables")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs per query after warm-up")
    parser.add_argument("--out", default="docs/benchmarks/postgres_index.md", help="Output Markdown path")
    parser.add_argument("--drop-after", action="store_true", help="Drop benchmark indexes after running")
    return parser.parse_args()


def main() -> None:
    """Entrypoint: measures before/after query plans, writes report, and prints summary."""
    args = parse_args()
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=args.pg_db,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    conn.autocommit = True
    cur = conn.cursor()
    schema = args.schema

    try:
        # Keep JIT off so one-off compilation doesn't skew short indexed queries
        cur.execute("SET jit = off")

        for _, _, idx_name, _ in QUERIES:
            if idx_name:
                cur.execute(f"DROP INDEX IF EXISTS {schema}.{idx_name}")

        cur.execute(f"ANALYZE {schema}.fact_trips")
        cur.execute(f"ANALYZE {schema}.mart_driver_monthly")

        params = fetch_sample_params(cur, schema)
        cur.execute(
            f"SELECT COUNT(*), pg_size_pretty(pg_total_relation_size('{schema}.fact_trips')), "
            f"pg_relation_size('{schema}.fact_trips') FROM {schema}.fact_trips"
        )
        n_rows, table_pretty, table_bytes = cur.fetchone()

        print(f"[INFO] Running BEFORE-index benchmark on {n_rows:,} rows ({table_pretty})...", flush=True)
        before = measure_queries(cur, schema, params, args.runs)

        build_times: dict[str, float] = {}
        for _, _, idx_name, ddl_tmpl in QUERIES:
            if idx_name and ddl_tmpl:
                t_start = time.perf_counter()
                cur.execute(ddl_tmpl.format(s=schema))
                build_times[idx_name] = time.perf_counter() - t_start
                print(f"  -> Created {idx_name} ({build_times[idx_name]:.2f}s)", flush=True)

        cur.execute(f"ANALYZE {schema}.fact_trips")
        cur.execute(f"ANALYZE {schema}.mart_driver_monthly")

        print("[INFO] Running AFTER-index benchmark...", flush=True)
        after = measure_queries(cur, schema, params, args.runs)

        idx_sizes: dict[str, tuple[int, str]] = {}
        for _, _, idx_name, _ in QUERIES:
            if idx_name:
                cur.execute(
                    f"SELECT pg_relation_size('{schema}.{idx_name}'), "
                    f"pg_size_pretty(pg_relation_size('{schema}.{idx_name}'))"
                )
                idx_sizes[idx_name] = cur.fetchone()

        if args.drop_after:
            for _, _, idx_name, _ in QUERIES:
                if idx_name:
                    cur.execute(f"DROP INDEX IF EXISTS {schema}.{idx_name}")
    finally:
        cur.close()
        conn.close()

    lines = [
        "# PostgreSQL Indexing Benchmark",
        "",
        f"Target: `{args.pg_db}.{schema}.fact_trips` (**{n_rows:,} rows**, **{table_pretty}** total). "
        f"Median of {args.runs} runs, `EXPLAIN (ANALYZE, BUFFERS)`, `jit = off`.",
        (
            f"Parameters: `driver_id = '{params['driver']}'`, "
            f"route `{params['pu_zone']} -> {params['do_zone']}` at `pickup_hour = {params['hour']}`, "
            f"day `{params['t0']:%Y-%m-%d}`."
        ),
        "",
        "| Query | Before (Scan / ms / Buffers) | After (Scan / ms / Buffers) | Speed-up |",
        "| :--- | :--- | :--- | :---: |",
    ]

    for label, _, _, _ in QUERIES:
        b = before[label]
        a = after[label]
        sp = format_speedup(b["ms"], a["ms"])
        lines.append(
            f"| {label} | {b['scan']} / {b['ms']:.2f} ms / {b['buffers']:,} | "
            f"{a['scan']} / {a['ms']:.2f} ms / {a['buffers']:,} | **{sp}** |"
        )

    lines.extend([
        "",
        "| Index | Size | % of Fact Heap | Build Time |",
        "| :--- | :---: | :---: | :---: |",
    ])
    for idx_name, (idx_bytes, idx_pretty) in idx_sizes.items():
        pct = (idx_bytes / table_bytes) * 100.0
        lines.append(f"| `{idx_name}` | {idx_pretty} | {pct:.1f}% | {build_times[idx_name]:.2f}s |")

    lines.extend([
        "",
        "**Takeaway:** B-Tree indexes convert selective queries from full `Seq Scan`s into `Index Scan` / `Bitmap Heap Scan`s "
        "(cutting buffer reads and latency dramatically), while the full-table aggregate control (`Q5`) stays a `Seq Scan` "
        "because reading 100% of rows gains nothing from an index.",
    ])

    out_dir = os.path.dirname(args.out)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    json_path = args.out.rsplit(".", 1)[0] + ".json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "rows": n_rows,
                "table_size": table_pretty,
                "params": params,
                "before": before,
                "after": after,
                "build_times": build_times,
            },
            f,
            indent=2,
            default=str,
        )

    print("\n" + "\n".join(lines))


if __name__ == "__main__":
    main()
