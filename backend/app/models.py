from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field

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
