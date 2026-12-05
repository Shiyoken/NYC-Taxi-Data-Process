"""Unit test for src/datahub_emitter.py using an in-memory fake emitter (no DataHub required)."""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

from src.datahub_emitter import build_dataset_urn, emit_validation_assertions


class FakeEmitter:
    """Records emitted DataHub proposals in memory."""

    def __init__(self) -> None:
        self.events = []

    def emit(self, proposal) -> None:
        self.events.append(proposal)


def test_build_dataset_urn() -> None:
    urn = build_dataset_urn("delta-lake", "silver.silver_trips")
    assert urn == "urn:li:dataset:(urn:li:dataPlatform:delta-lake,silver.silver_trips,PROD)"


def test_missing_report_returns_zero() -> None:
    assert emit_validation_assertions("/nonexistent/report.json") == 0


def test_emit_validation_assertions_with_fake_emitter() -> None:
    # Skip full MCP emission check on host venv if acryl-datahub is only installed in Airflow image.
    try:
        import datahub  # noqa: F401
    except ImportError:
        print("Skipping MCP emit check (acryl-datahub not installed in host venv).")
        return

    report = {
        "pipeline": "dp1_bronze_to_silver",
        "passed": True,
        "checks": [
            {
                "table": "silver.silver_trips",
                "platform": "delta-lake",
                "check_name": "unique_trip_id",
                "column": "trip_id",
                "passed": True,
                "details": "duplicates=0",
            },
            {
                "table": "silver.silver_drivers_scd2",
                "platform": "delta-lake",
                "check_name": "scd2_valid",
                "column": "",
                "passed": False,
                "details": "bad_active=1",
            },
        ],
    }

    with tempfile.TemporaryDirectory() as tmp_dir:
        report_file = Path(tmp_dir) / "validation_silver.json"
        report_file.write_text(json.dumps(report), encoding="utf-8")

        fake = FakeEmitter()
        count = emit_validation_assertions(str(report_file), emitter=fake)
        assert count == 2
        # Each check emits 2 aspects: AssertionInfoClass + AssertionRunEventClass.
        assert len(fake.events) == 4


if __name__ == "__main__":
    test_build_dataset_urn()
    test_missing_report_returns_zero()
    test_emit_validation_assertions_with_fake_emitter()
    print("ALL datahub_emitter tests PASSED")
