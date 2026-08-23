# Medallion Console

A local MVP for onboarding datasets into a production medallion architecture. It models source discovery, ingestion recommendation, configuration generation, a Bronze/Silver/Quarantine run, and operational quality reporting.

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

Open http://localhost:5173. The UI uses demo data if the API is unavailable, so the workflow can still be explored while the backend is being installed.

## Test

```bash
cd backend
source .venv/bin/activate
pytest
```

## Next integration points

- Replace the in-memory dataset repository with Unity Catalog and Delta Lake adapters.
- Add source connection secrets through a managed secret scope rather than storing credentials in configuration.
- Package jobs, pipelines, Python wheels, and environment targets through Databricks Asset Bundles.
