"""Databricks Jobs adapter — Bronze-Silver pipeline submission and result parsing."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from app.config import get_settings
from app.models import DatasetConfig

_DEMO_RESULT: dict[str, object] = {
    "status": "completed",
    "records_read": 12840,
    "records_written": 12694,
    "records_rejected": 146,
    "duration_seconds": 42,
    "layers": {"bronze": "written", "silver": "written", "quarantine": "written"},
    "quality": {"null_percent": 0.8, "duplicates": 37, "schema_failures": 0, "rule_failures": 109},
}


def _client():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient()


def submit_run(dataset: DatasetConfig) -> dict[str, object]:
    """
    Submit a Bronze-Silver pipeline run for the given dataset.

    When MEDALLION_JOB_ID is set, submits a real Databricks job run and blocks
    until completion (up to 10 minutes). Falls back to demo data otherwise so
    the console stays functional without a live cluster.
    """
    cfg = get_settings()
    if not cfg.pipeline_configured:
        return {
            "run_id": f"run_{uuid4().hex[:8]}",
            "dataset": dataset.name,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            **_DEMO_RESULT,
        }

    w = _client()
    waiter = w.jobs.run_now(
        job_id=int(cfg.pipeline_job_id),
        python_named_params={
            "dataset_name": dataset.name,
            "catalog": cfg.catalog,
            "source_type": dataset.source.type,
            "source_object": dataset.source.object,
            "ingestion_mode": dataset.ingestion_mode,
            "primary_keys": ",".join(dataset.primary_keys),
            "quality_rules": json.dumps(dataset.quality_rules),
        },
    )

    run = waiter.result(timeout=timedelta(minutes=10))

    result_state = run.state.result_state if run.state else None
    status = "completed" if result_state and result_state.value == "SUCCESS" else "failed"

    start_ms: int = run.start_time or 0
    end_ms: int = run.end_time or 0
    duration = max(0, (end_ms - start_ms) // 1000)

    metrics = _parse_metrics(w, run.run_id) if run.run_id else {}

    return {
        "run_id": f"run_{run.run_id}",
        "dataset": dataset.name,
        "status": status,
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "records_read": metrics.get("records_read", 0),
        "records_written": metrics.get("records_written", 0),
        "records_rejected": metrics.get("records_rejected", 0),
        "duration_seconds": duration,
        "layers": {
            "bronze": "written",
            "silver": "written" if status == "completed" else "failed",
            "quarantine": "written",
        },
        "quality": metrics.get("quality", {
            "null_percent": 0, "duplicates": 0, "schema_failures": 0, "rule_failures": 0,
        }),
    }


def _parse_metrics(w, run_id: int) -> dict[str, object]:
    """
    Parse structured metrics from the silver job's stdout.
    The job emits a line starting with 'METRICS:' followed by a JSON object.
    """
    try:
        output = w.jobs.get_run_output(run_id=run_id)
        logs: str = getattr(output, "logs", "") or ""
        for line in reversed(logs.splitlines()):
            if line.startswith("METRICS:"):
                return json.loads(line[len("METRICS:"):])
    except Exception:
        pass
    return {}
