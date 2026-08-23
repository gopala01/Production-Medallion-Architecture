"""Databricks secret scope adapter — source credential storage."""
from __future__ import annotations

from app.config import get_settings


def _client():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient()


def _ensure_scope(w, scope: str) -> None:
    existing = {s.name for s in w.secrets.list_scopes()}
    if scope not in existing:
        w.secrets.create_scope(scope=scope)


def put_source_credentials(source_name: str, credentials: dict[str, str]) -> bool:
    """
    Store JDBC/connection credentials under a named prefix in the secret scope.

    Key pattern: {source_name}_{field}
    e.g. postgres_dev_jdbc_url, postgres_dev_user, postgres_dev_password

    Returns True on success, False when Databricks is not configured.
    """
    cfg = get_settings()
    if not cfg.configured:
        return False
    try:
        w = _client()
        _ensure_scope(w, cfg.secret_scope)
        prefix = source_name.replace("-", "_")
        for field, value in credentials.items():
            w.secrets.put_secret(
                scope=cfg.secret_scope,
                key=f"{prefix}_{field}",
                string_value=value,
            )
        return True
    except Exception:
        return False


def get_secret(key: str) -> str | None:
    """Retrieve a single secret value. Returns None when unconfigured or missing."""
    cfg = get_settings()
    if not cfg.configured:
        return None
    try:
        w = _client()
        response = w.secrets.get_secret(scope=cfg.secret_scope, key=key)
        import base64
        # SDK returns value as base64-encoded bytes
        return base64.b64decode(response.value).decode() if response.value else None
    except Exception:
        return None


def list_source_keys(source_name: str) -> list[str]:
    """List all secret keys stored for a given source connection name."""
    cfg = get_settings()
    if not cfg.configured:
        return []
    try:
        w = _client()
        prefix = source_name.replace("-", "_") + "_"
        return [
            s.key for s in w.secrets.list_secrets(scope=cfg.secret_scope)
            if s.key and s.key.startswith(prefix)
        ]
    except Exception:
        return []
