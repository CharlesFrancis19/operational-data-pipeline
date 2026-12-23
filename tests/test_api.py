"""Tests for the Operational Data API (src.api).

Runs against the real pipeline warehouse via FastAPI's TestClient — the
service must serve the gold star schema the pipeline built.
"""

import pytest
from fastapi.testclient import TestClient

from src.api import app

client = TestClient(app)


def test_health_reports_indexed_modules():
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["modules_indexed"] == 1200


def test_module_index_paging_and_shape():
    resp = client.get("/api/modules", params={"limit": 5, "offset": 0})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1200
    assert len(body["items"]) == 5
    item = body["items"][0]
    for field in ("module_id", "serial_number", "module_type", "production_line",
                  "test_count", "first_pass_yield"):
        assert field in item


def test_module_index_filter_by_line():
    resp = client.get("/api/modules", params={"production_line": "Line A", "limit": 500})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] > 0
    assert all(i["production_line"] == "Line A" for i in body["items"])


def test_module_retrieval_round_trip():
    first = client.get("/api/modules", params={"limit": 1}).json()["items"][0]
    resp = client.get(f"/api/modules/{first['module_id']}")
    assert resp.status_code == 200
    assert resp.json()["serial_number"] == first["serial_number"]


def test_module_not_found():
    resp = client.get("/api/modules/NO-SUCH-MODULE")
    assert resp.status_code == 404


def test_production_summary_numbers():
    resp = client.get("/api/production/summary")
    assert resp.status_code == 200
    body = resp.json()
    assert body["modules_produced"] == 1200
    assert body["tests_run"] > 0
    assert 0 < body["first_pass_yield_pct"] <= 100


def test_yield_groupings():
    for group_by in ("production_line", "module_type", "shift"):
        resp = client.get("/api/production/yield", params={"group_by": group_by})
        assert resp.status_code == 200
        groups = resp.json()["groups"]
        assert groups, group_by
        assert sum(g["modules"] for g in groups) == 1200


def test_defect_pareto_is_ordered():
    resp = client.get("/api/defects/pareto")
    assert resp.status_code == 200
    body = resp.json()
    counts = [r["occurrences"] for r in body["pareto"]]
    assert counts == sorted(counts, reverse=True)
    assert sum(counts) == body["total_defects"]


def test_dashboard_renders():
    resp = client.get("/dashboard")
    assert resp.status_code == 200
    assert "Operational Data Dashboard" in resp.text
    assert "First-pass yield" in resp.text


def test_openapi_docs_available():
    resp = client.get("/openapi.json")
    assert resp.status_code == 200
    assert "/api/modules" in resp.json()["paths"]
