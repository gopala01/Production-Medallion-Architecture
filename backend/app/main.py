from __future__ import annotations

from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from app.adapters import catalog as catalog_adapter
from app.adapters import pipeline as pipeline_adapter
from app.adapters import secrets as secrets_adapter
from app.config import get_settings
from app.models import DatasetConfig, IngestionMode, OnboardRequest, Source, SourceType

app = FastAPI(title="Medallion Platform API", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# In-memory dataset store — seeded with a demo record.
# Populated from Unity Catalog on first /api/datasets call when configured.
_DEMO_SOURCE = Source(
    type="postgres",
    name="postgres_dev",
    object="public.customers",
    has_cdc=True,
    has_watermark=True,
    continuous=False,
)
_DEMO_DATASET = DatasetConfig(
    name="customers",
    source=_DEMO_SOURCE,
    ingestion_mode="cdc",
    primary_keys=["customer_id"],
    sequence_column="updated_at",
    bronze_table="platform.bronze.customers",
    silver_table="platform.silver.customers",
    quarantine_table="platform.quarantine.customers",
    quality_rules=[
        {"column": "customer_id", "rule": "not_null"},
        {"column": "customer_id", "rule": "unique"},
        {"column": "age", "rule": "range", "min": 0, "max": 120},
    ],
)
_datasets: dict[str, DatasetConfig] = {"customers": _DEMO_DATASET}
_uc_loaded = False


def _recommend_mode(source: Source) -> tuple[IngestionMode, str, float]:
    if source.continuous or source.type == "kafka":
        return "streaming", "Continuous events need a low-latency stream.", 0.94
    if source.has_cdc:
        return "cdc", "Change data capture preserves inserts, updates, and deletes.", 0.94
    if source.has_watermark:
        return "incremental", "A reliable watermark makes incremental loads efficient.", 0.94
    return "snapshot", "No reliable change signal was found, so use periodic snapshots.", 0.81


@app.get("/api/health")
def health() -> dict[str, str]:
    cfg = get_settings()
    return {"status": "ok", "databricks": "connected" if cfg.configured else "demo"}


@app.get("/api/sources")
def sources() -> list[dict[str, object]]:
    return [
        {"type": "postgres", "label": "PostgreSQL", "detail": "Databases", "icon": "database"},
        {"type": "files", "label": "Files", "detail": "CSV, JSON, Parquet", "icon": "file"},
        {"type": "object_storage", "label": "Object storage", "detail": "ADLS or S3", "icon": "cloud"},
        {"type": "kafka", "label": "Kafka", "detail": "Event stream", "icon": "radio"},
    ]


@app.post("/api/recommend")
def recommend(source: Source) -> dict[str, object]:
    mode, reason, confidence = _recommend_mode(source)
    return {"mode": mode, "reason": reason, "confidence": confidence}


@app.post("/api/onboard", response_model=DatasetConfig)
def onboard(request: OnboardRequest) -> DatasetConfig:
    mode, _, _ = _recommend_mode(request.source)
    object_name = request.source.object.rsplit("/", 1)[-1].split(".")[0]
    name = object_name or "new_dataset"
    cfg = get_settings()

    config = DatasetConfig(
        name=name,
        source=request.source,
        ingestion_mode=mode,
        primary_keys=["id"],
        sequence_column="updated_at" if mode in ("cdc", "incremental") else None,
        bronze_table=f"{cfg.catalog}.bronze.{name}",
        silver_table=f"{cfg.catalog}.silver.{name}",
        quarantine_table=f"{cfg.catalog}.quarantine.{name}",
        quality_rules=[
            {"column": "id", "rule": "not_null"},
            {"column": "id", "rule": "unique"},
        ],
    )
    _datasets[name] = config

    # Ensure the three schemas exist in Unity Catalog.
    if cfg.configured:
        try:
            catalog_adapter.ensure_schemas()
        except Exception:
            pass

    return config


@app.get("/api/datasets", response_model=list[DatasetConfig])
def datasets() -> list[DatasetConfig]:
    global _uc_loaded
    if not _uc_loaded:
        uc = catalog_adapter.list_datasets()
        if uc is not None:
            for d in uc:
                _datasets[d.name] = d
        _uc_loaded = True
    return list(_datasets.values())


@app.post("/api/datasets/{dataset_name}/run")
def run_dataset(dataset_name: str) -> dict[str, object]:
    dataset = _datasets.get(dataset_name)
    if dataset is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_name}' not found.")
    return pipeline_adapter.submit_run(dataset)


@app.post("/api/datasets/{dataset_name}/credentials")
def store_credentials(
    dataset_name: str,
    credentials: dict[str, str],
) -> dict[str, object]:
    """
    Store source connection credentials in the Databricks secret scope.
    Keys are namespaced under the source connection name to allow reuse
    across multiple datasets sharing the same source.
    """
    dataset = _datasets.get(dataset_name)
    if dataset is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_name}' not found.")
    ok = secrets_adapter.put_source_credentials(dataset.source.name, credentials)
    scope = get_settings().secret_scope
    return {
        "stored": ok,
        "scope": scope if ok else None,
        "prefix": dataset.source.name.replace("-", "_") if ok else None,
        "message": (
            f"Credentials written to secret scope '{scope}'."
            if ok
            else "Databricks not configured — credentials not persisted."
        ),
    }
