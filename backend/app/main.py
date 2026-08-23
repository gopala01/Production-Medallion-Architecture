from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal, Optional
from uuid import uuid4

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

app = FastAPI(title="Medallion Platform API", version="0.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SourceType = Literal["postgres", "files", "object_storage", "kafka"]
IngestionMode = Literal["cdc", "incremental", "streaming", "snapshot"]

class Source(BaseModel):
    type: SourceType
    name: str
    object: str
    has_cdc: bool = False
    has_watermark: bool = True
    continuous: bool = False

class DatasetConfig(BaseModel):
    name: str
    source: Source
    ingestion_mode: IngestionMode
    primary_keys: list[str] = Field(default_factory=list)
    sequence_column: Optional[str] = None
    bronze_table: str
    silver_table: str
    quarantine_table: str
    quality_rules: list[dict[str, object]] = Field(default_factory=list)

class OnboardRequest(BaseModel):
    source: Source
    confirmed: bool = False

DATASET = DatasetConfig(
    name="customers",
    source=Source(type="postgres", name="postgres_dev", object="public.customers", has_cdc=True),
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

@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}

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
    if source.continuous or source.type == "kafka":
        mode, reason = "streaming", "Continuous events need a low-latency stream."
    elif source.has_cdc:
        mode, reason = "cdc", "Change data capture preserves inserts, updates, and deletes."
    elif source.has_watermark:
        mode, reason = "incremental", "A reliable watermark makes incremental loads efficient."
    else:
        mode, reason = "snapshot", "No reliable change signal was found, so use periodic snapshots."
    return {"mode": mode, "reason": reason, "confidence": 0.94 if mode != "snapshot" else 0.81}

@app.post("/api/onboard", response_model=DatasetConfig)
def onboard(request: OnboardRequest) -> DatasetConfig:
    recommendation = recommend(request.source)
    object_name = request.source.object.rsplit("/", 1)[-1].split(".")[0]
    name = object_name or "new_dataset"
    return DatasetConfig(
        name=name,
        source=request.source,
        ingestion_mode=recommendation["mode"],
        primary_keys=["id"],
        sequence_column="updated_at" if recommendation["mode"] in ("cdc", "incremental") else None,
        bronze_table=f"platform.bronze.{name}",
        silver_table=f"platform.silver.{name}",
        quarantine_table=f"platform.quarantine.{name}",
        quality_rules=[
            {"column": "id", "rule": "not_null"},
            {"column": "id", "rule": "unique"},
        ],
    )

@app.get("/api/datasets", response_model=list[DatasetConfig])
def datasets() -> list[DatasetConfig]:
    return [DATASET]

@app.post("/api/datasets/{dataset_name}/run")
def run_dataset(dataset_name: str) -> dict[str, object]:
    return {
        "run_id": f"run_{uuid4().hex[:8]}",
        "dataset": dataset_name,
        "status": "completed",
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "records_read": 12840,
        "records_written": 12694,
        "records_rejected": 146,
        "duration_seconds": 42,
        "layers": {"bronze": "written", "silver": "written", "quarantine": "written"},
        "quality": {"null_percent": 0.8, "duplicates": 37, "schema_failures": 0, "rule_failures": 109},
    }
