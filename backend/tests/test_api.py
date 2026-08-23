from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_recommends_cdc_for_postgres_source():
    response = client.post("/api/recommend", json={
        "type": "postgres", "name": "postgres_dev", "object": "public.customers",
        "has_cdc": True, "has_watermark": True, "continuous": False,
    })
    assert response.status_code == 200
    assert response.json()["mode"] == "cdc"


def test_runs_dataset_and_returns_quality_summary():
    response = client.post("/api/datasets/customers/run")
    assert response.status_code == 200
    assert response.json()["status"] == "completed"
    assert response.json()["quality"]["duplicates"] == 37
