"""Unity Catalog adapter — schema and table management."""
from __future__ import annotations

from app.config import get_settings
from app.models import DatasetConfig, Source


def _client():
    from databricks.sdk import WorkspaceClient
    # SDK picks up DATABRICKS_HOST + DATABRICKS_TOKEN from environment automatically.
    return WorkspaceClient()


def ensure_schemas() -> None:
    """Create bronze/silver/quarantine schemas if they do not exist."""
    cfg = get_settings()
    w = _client()
    existing = {s.name for s in w.schemas.list(catalog_name=cfg.catalog)}
    for schema in ("bronze", "silver", "quarantine"):
        if schema not in existing:
            w.schemas.create(name=schema, catalog_name=cfg.catalog)


def list_datasets() -> list[DatasetConfig] | None:
    """
    Return datasets registered in Unity Catalog bronze schema.
    Returns None when Databricks is not configured so callers fall back to demo data.
    """
    cfg = get_settings()
    if not cfg.configured:
        return None
    try:
        w = _client()
        tables = list(w.tables.list(catalog_name=cfg.catalog, schema_name="bronze"))
        results = []
        for t in tables:
            name = t.name or "unknown"
            props: dict[str, str] = t.properties or {}
            results.append(DatasetConfig(
                name=name,
                source=Source(
                    type=props.get("medallion.source_type", "postgres"),  # type: ignore[arg-type]
                    name=props.get("medallion.source_name", ""),
                    object=props.get("medallion.source_object", ""),
                    has_cdc=props.get("medallion.has_cdc", "false") == "true",
                    has_watermark=props.get("medallion.has_watermark", "true") == "true",
                    continuous=props.get("medallion.continuous", "false") == "true",
                ),
                ingestion_mode=props.get("medallion.ingestion_mode", "snapshot"),  # type: ignore[arg-type]
                primary_keys=props.get("medallion.primary_keys", "id").split(","),
                sequence_column=props.get("medallion.sequence_column") or None,
                bronze_table=f"{cfg.catalog}.bronze.{name}",
                silver_table=f"{cfg.catalog}.silver.{name}",
                quarantine_table=f"{cfg.catalog}.quarantine.{name}",
                quality_rules=[],
            ))
        return results
    except Exception:
        return None


def register_table_properties(config: DatasetConfig) -> None:
    """
    Stamp dataset config as TBLPROPERTIES on the bronze table so it survives
    across restarts and is discoverable via list_datasets().

    Requires the bronze table to already exist (created by the first job run).
    """
    cfg = get_settings()
    if not cfg.configured or not cfg.warehouse_id:
        return
    try:
        w = _client()
        props = {
            "medallion.source_type": config.source.type,
            "medallion.source_name": config.source.name,
            "medallion.source_object": config.source.object,
            "medallion.has_cdc": str(config.source.has_cdc).lower(),
            "medallion.has_watermark": str(config.source.has_watermark).lower(),
            "medallion.continuous": str(config.source.continuous).lower(),
            "medallion.ingestion_mode": config.ingestion_mode,
            "medallion.primary_keys": ",".join(config.primary_keys),
            "medallion.sequence_column": config.sequence_column or "",
        }
        kv = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        w.statement_execution.execute_statement(
            warehouse_id=cfg.warehouse_id,
            statement=f"ALTER TABLE {config.bronze_table} SET TBLPROPERTIES ({kv})",
            wait_timeout="30s",
        )
    except Exception:
        pass
