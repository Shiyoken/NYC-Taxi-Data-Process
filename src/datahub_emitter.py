"""Pushes Spark validation JSON reports into DataHub as Dataset Assertions.

Table entities and DAG-to-table lineage are captured automatically by DataHubPlugin
from Airflow inlets/outlets; this module only sends PASS/FAIL validation results.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path


def build_dataset_urn(platform: str, table_name: str, env: str = "PROD") -> str:
    """Builds the DataHub Dataset URN matching Airflow DatahubDataset entities."""
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{table_name},{env})"


def emit_validation_assertions(
    report_path: str,
    gms_url: str | None = None,
    emitter=None,
) -> int:
    """Reads a Spark validation report JSON and emits each check to DataHub.

    Returns the number of assertions emitted (0 if report missing or GMS unreachable).
    """
    report_file = Path(report_path)
    if not report_file.exists():
        print(f"[datahub_emitter] Report not found, skipping: {report_path}")
        return 0

    report = json.loads(report_file.read_text(encoding="utf-8"))
    pipeline_name = report.get("pipeline", "nyc_pipeline")
    target_gms_url = gms_url or os.getenv("DATAHUB_GMS_URL", "http://datahub-gms:8080")
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    run_id = f"{pipeline_name}_{now_ms}"

    try:
        from datahub.emitter.mcp import MetadataChangeProposalWrapper
        from datahub.emitter.rest_emitter import DataHubRestEmitter
        from datahub.metadata.schema_classes import (
            AssertionInfoClass,
            AssertionResultClass,
            AssertionResultTypeClass,
            AssertionRunEventClass,
            AssertionRunStatusClass,
            AssertionStdOperatorClass,
            AssertionTypeClass,
            DatasetAssertionInfoClass,
            DatasetAssertionScopeClass,
        )

        client = emitter or DataHubRestEmitter(gms_server=target_gms_url)
        emitted = 0

        for check in report.get("checks", []):
            platform = check.get("platform", "delta-lake")
            table_name = check["table"]
            check_name = check["check_name"]
            column_name = check.get("column", "")
            passed = bool(check["passed"])
            details = str(check.get("details", ""))

            dataset_urn = build_dataset_urn(platform, table_name)
            safe_id = re.sub(r"[^a-zA-Z0-9_.-]+", "_", f"{pipeline_name}.{table_name}.{check_name}.{column_name}").strip("_")
            assertion_urn = f"urn:li:assertion:{safe_id}"

            scope = DatasetAssertionScopeClass.DATASET_COLUMN if column_name else DatasetAssertionScopeClass.DATASET_ROWS
            fields = [f"urn:li:schemaField:({dataset_urn},{column_name})"] if column_name else []

            client.emit(
                MetadataChangeProposalWrapper(
                    entityUrn=assertion_urn,
                    aspect=AssertionInfoClass(
                        type=AssertionTypeClass.DATASET,
                        description=f"{check_name}: {details}",
                        datasetAssertion=DatasetAssertionInfoClass(
                            dataset=dataset_urn,
                            scope=scope,
                            fields=fields,
                            operator=AssertionStdOperatorClass._NATIVE_,
                            nativeType=check_name,
                        ),
                    ),
                )
            )
            client.emit(
                MetadataChangeProposalWrapper(
                    entityUrn=assertion_urn,
                    aspect=AssertionRunEventClass(
                        timestampMillis=now_ms,
                        asserteeUrn=dataset_urn,
                        runId=run_id,
                        assertionUrn=assertion_urn,
                        status=AssertionRunStatusClass.COMPLETE,
                        result=AssertionResultClass(
                            type=AssertionResultTypeClass.SUCCESS if passed else AssertionResultTypeClass.FAILURE,
                            nativeResults={"pipeline": pipeline_name, "check": check_name, "details": details},
                        ),
                    ),
                )
            )
            emitted += 1

        print(f"[datahub_emitter] Emitted {emitted} assertions for {pipeline_name} -> {target_gms_url}")
        return emitted
    except Exception as exc:
        # shortcut: warn instead of failing the DAG if DataHub governance profile is stopped
        print(f"[datahub_emitter] WARNING — skipped DataHub emit for {pipeline_name}: {exc}")
        return 0
