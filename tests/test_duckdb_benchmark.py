"""Offline unit test for benchmarks/benchmark_duckdb_delta.py (no MinIO or Postgres required)."""
from __future__ import annotations

import duckdb

from benchmarks.benchmark_duckdb_delta import (
    build_benchmark_queries,
    format_speedup,
    normalize_http_endpoint,
)


def test_helpers() -> None:
    assert normalize_http_endpoint("http://localhost:9000/") == "http://localhost:9000"
    assert normalize_http_endpoint("localhost:9000") == "http://localhost:9000"
    assert format_speedup(1000.0, 200.0) == "DuckDB 5.0x faster"
    assert format_speedup(50.0, 200.0) == "Postgres 4.0x faster"


def test_duckdb_queries_on_synthetic_tables() -> None:
    con = duckdb.connect()
    con.execute(
        """
        CREATE TABLE dim_zone (zone_id INT, zone_name VARCHAR, borough VARCHAR);
        INSERT INTO dim_zone VALUES (132, 'JFK Airport', 'Queens'), (161, 'Midtown', 'Manhattan');

        CREATE TABLE fact_trips (
            year_month VARCHAR, pu_zone_id INT, driver_id VARCHAR,
            pickup_hour INT, total_rider_fare DOUBLE,
            request_to_pickup_sec DOUBLE, avg_speed_mph DOUBLE
        );
        INSERT INTO fact_trips VALUES
            ('2024-11', 132, 'D00000001', 9, 65.0, 180.0, 24.5),
            ('2024-11', 161, 'D00000001', 9, 25.0, 120.0, 12.0),
            ('2025-08', 132, 'D00000002', 14, 70.0, 200.0, 22.0);
        CREATE VIEW fact_trips_all AS SELECT * FROM fact_trips;
        """
    )

    queries = build_benchmark_queries("2024-11", "D00000001")
    assert len(queries) == 4
    for q in queries:
        rows = con.execute(q["duckdb_sql"]).fetchall()
        assert len(rows) > 0, f"Query {q['id']} returned 0 rows"

    q4_rows = con.execute(queries[3]["duckdb_sql"]).fetchall()
    assert [r[0] for r in q4_rows] == ["2024-11", "2025-08"]
    con.close()


if __name__ == "__main__":
    test_helpers()
    test_duckdb_queries_on_synthetic_tables()
    print("ALL duckdb_benchmark tests PASSED")
