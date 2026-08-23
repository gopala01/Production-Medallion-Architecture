from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Settings:
    databricks_host: str
    databricks_token: str
    catalog: str
    secret_scope: str
    pipeline_job_id: str
    warehouse_id: str

    @property
    def configured(self) -> bool:
        return bool(self.databricks_host and self.databricks_token)

    @property
    def pipeline_configured(self) -> bool:
        return self.configured and bool(self.pipeline_job_id)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        databricks_host=os.getenv("DATABRICKS_HOST", ""),
        databricks_token=os.getenv("DATABRICKS_TOKEN", ""),
        catalog=os.getenv("MEDALLION_CATALOG", "platform"),
        secret_scope=os.getenv("MEDALLION_SECRET_SCOPE", "medallion"),
        pipeline_job_id=os.getenv("MEDALLION_JOB_ID", ""),
        warehouse_id=os.getenv("DATABRICKS_WAREHOUSE_ID", ""),
    )
