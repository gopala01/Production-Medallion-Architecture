# Medallion Console

A control plane for onboarding datasets into a production medallion architecture. Covers source discovery, ingestion recommendation, configuration generation, a Bronze/Silver/Quarantine pipeline run, and operational quality reporting.

The console works in **demo mode** without any Databricks credentials — all API calls fall back to static data. Set the environment variables below to connect to a real workspace.

## Run locally

Backend:

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

Frontend, in another terminal:

```bash
cd frontend
npm install
npm run dev
```

Open http://localhost:5173.

## Databricks integration

Set these environment variables before starting the backend to connect to a real workspace:

| Variable | Description |
|---|---|
| `DATABRICKS_HOST` | Workspace URL, e.g. `https://adb-xxx.azuredatabricks.net` |
| `DATABRICKS_TOKEN` | Personal access token or service principal token |
| `MEDALLION_CATALOG` | Unity Catalog name (default: `platform`) |
| `MEDALLION_SECRET_SCOPE` | Secret scope name for source credentials (default: `medallion`) |
| `MEDALLION_JOB_ID` | Job ID of the deployed Bronze-Silver pipeline |
| `DATABRICKS_WAREHOUSE_ID` | SQL warehouse ID for schema DDL and table property writes |

When configured:

- **`GET /api/datasets`** — reads registered tables from Unity Catalog `bronze` schema instead of the in-memory demo record.
- **`POST /api/onboard`** — creates `bronze`, `silver`, and `quarantine` schemas in Unity Catalog if they do not exist.
- **`POST /api/datasets/{name}/run`** — submits the deployed Databricks job, waits up to 10 minutes, and returns actual record counts parsed from job output.
- **`POST /api/datasets/{name}/credentials`** — writes JDBC/connection credentials into the secret scope so the job can read them without embedding secrets in configuration.

## Databricks Asset Bundle

The `databricks.yml` bundle defines the Bronze-Silver pipeline job and packages the Python wheel from `jobs/`.

```bash
# Deploy to dev
databricks bundle deploy --var databricks_host=https://adb-xxx.azuredatabricks.net

# Deploy to prod
databricks bundle deploy -t prod --var databricks_host=https://adb-xxx.azuredatabricks.net

# Run a pipeline manually
databricks bundle run bronze_silver_pipeline \
  -t dev \
  --python-named-params "dataset_name=customers,catalog=platform"
```

The bundle builds the `medallion_jobs` wheel automatically before deploying. After deployment, copy the job ID from the Databricks UI into `MEDALLION_JOB_ID`.

### Pipeline jobs

| Entry point | Task |
|---|---|
| `ingest_bronze` | Reads from source (Postgres via JDBC, files, object storage, or Kafka) and writes raw data to `{catalog}.bronze.{dataset}` as a Delta table |
| `promote_silver` | Reads Bronze, applies quality rules (not-null, range, dedup), writes passing rows to Silver and failing rows to Quarantine, emits record counts |

Source credentials for the bronze job are pulled from the secret scope at runtime using the pattern `{source_name}_{field}` (e.g. `postgres_dev_jdbc_url`, `postgres_dev_user`, `postgres_dev_password`).

## Test

```bash
cd backend
source .venv/bin/activate
pytest
```

## Project structure

```
backend/
  app/
    config.py          # Environment-based settings
    models.py          # Pydantic models (Source, DatasetConfig, …)
    adapters/
      catalog.py       # Unity Catalog — schema and table management
      secrets.py       # Databricks secret scope — credential storage
      pipeline.py      # Jobs API — pipeline submission and result parsing
    main.py            # FastAPI routes
  requirements.txt
  pytest.ini

jobs/
  medallion_jobs/
    bronze.py          # Bronze ingestion Spark job
    silver.py          # Silver promotion Spark job
  pyproject.toml       # Wheel build config (entry points)

frontend/
  src/main.tsx         # Single-file React app

databricks.yml         # Databricks Asset Bundle
```
