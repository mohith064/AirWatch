"""Integration tests for FastAPI endpoints, persistence, alerts, CSV export, and SSE."""

from __future__ import annotations

import asyncio
import json
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture()
def client(tmp_path):
    db_file = tmp_path / "test_airwatch.db"
    app = create_app(db_path=db_file, enable_simulator=False, seed_history_seconds=0)
    with TestClient(app) as tc:
        yield tc


def test_health_and_meta(client: TestClient):
    h = client.get("/api/health")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"
    assert h.json()["simulator_running"] is False

    meta = client.get("/api/meta")
    assert meta.status_code == 200
    data = meta.json()
    assert len(data["stations"]) >= 2
    assert {m["key"] for m in data["metrics"]} == {"temperature", "humidity", "pm25", "co2"}


def test_index_html_served(client: TestClient):
    resp = client.get("/")
    assert resp.status_code == 200
    assert "AirWatch" in resp.text
    assert 'id="trend-chart"' in resp.text


def test_ingest_validation_errors(client: TestClient):
    # Invalid metric
    r1 = client.post("/api/readings", json={"station_id": "lab-north", "metric": "noise", "value": 50})
    assert r1.status_code == 422

    # Out-of-range humidity
    r2 = client.post("/api/readings", json={"station_id": "lab-north", "metric": "humidity", "value": 150})
    assert r2.status_code == 422

    # Bad station_id
    r3 = client.post("/api/readings", json={"station_id": "BAD ID!", "metric": "co2", "value": 500})
    assert r3.status_code == 422


def test_batch_ingest_and_rolling_summary(client: TestClient):
    now = time.time()
    batch = {
        "readings": [
            {"station_id": "lab-north", "metric": "temperature", "value": 20.0, "timestamp": now - 90},
            {"station_id": "lab-north", "metric": "temperature", "value": 22.0, "timestamp": now - 40},
            {"station_id": "lab-north", "metric": "temperature", "value": 24.0, "timestamp": now - 10},
            {"station_id": "lab-north", "metric": "temperature", "value": 26.0, "timestamp": now},
        ]
    }
    resp = client.post("/api/readings/batch", json=batch)
    assert resp.status_code == 201
    assert resp.json()["count"] == 4

    # 60s window should include only 22, 24, 26 => avg 24.0
    summary = client.get("/api/summary?station_id=lab-north&window_seconds=60").json()
    temp = next(m for m in summary["metrics"] if m["metric"] == "temperature")
    assert temp["sample_count"] == 3
    assert abs(temp["rolling_avg"] - 24.0) < 1e-6
    assert temp["rolling_min"] == 22.0
    assert temp["rolling_max"] == 26.0

    # 300s window includes all 4 => avg 23.0
    summary_5m = client.get("/api/summary?station_id=lab-north&window_seconds=300").json()
    temp_5m = next(m for m in summary_5m["metrics"] if m["metric"] == "temperature")
    assert temp_5m["sample_count"] == 4
    assert abs(temp_5m["rolling_avg"] - 23.0) < 1e-6


def test_alert_lifecycle_trigger_escalate_ack_resolve(client: TestClient):
    now = time.time()
    # Set CO2 to evaluate on raw value for deterministic step testing.
    rule_resp = client.put(
        "/api/thresholds/co2",
        json={
            "warn_high": 900.0,
            "crit_high": 1200.0,
            "warn_low": None,
            "crit_low": None,
            "hysteresis": 50.0,
            "eval_mode": "raw",
            "window_seconds": 60,
            "enabled": True,
        },
    )
    assert rule_resp.status_code == 200

    # 1. Trigger warning
    r1 = client.post(
        "/api/readings",
        json={"station_id": "lab-north", "metric": "co2", "value": 980.0, "timestamp": now},
    )
    assert r1.status_code == 201
    alert = r1.json()["alert"]
    assert alert is not None
    assert alert["severity"] == "warning"
    alert_id = alert["id"]

    # 2. Repeated warning does not duplicate alert
    r2 = client.post(
        "/api/readings",
        json={"station_id": "lab-north", "metric": "co2", "value": 1020.0, "timestamp": now + 1},
    )
    assert r2.status_code == 201
    assert r2.json()["alert"] is None
    active = client.get("/api/alerts?status=active").json()["alerts"]
    assert len(active) == 1

    # 3. Escalate to critical
    r3 = client.post(
        "/api/readings",
        json={"station_id": "lab-north", "metric": "co2", "value": 1280.0, "timestamp": now + 2},
    )
    assert r3.status_code == 201
    assert r3.json()["alert"]["id"] == alert_id
    assert r3.json()["alert"]["severity"] == "critical"

    # 4. Acknowledge alert
    ack = client.post(f"/api/alerts/{alert_id}/acknowledge", json={"note": "Opened vent"})
    assert ack.status_code == 200
    assert ack.json()["alert"]["acknowledged_at"] is not None
    assert ack.json()["alert"]["ack_note"] == "Opened vent"

    # 5. Drop into hysteresis band (850..900) => stays active
    client.post(
        "/api/readings",
        json={"station_id": "lab-north", "metric": "co2", "value": 870.0, "timestamp": now + 3},
    )
    assert len(client.get("/api/alerts?status=active").json()["alerts"]) == 1

    # 6. Drop below warn_high - hysteresis (850) => resolves
    r_res = client.post(
        "/api/readings",
        json={"station_id": "lab-north", "metric": "co2", "value": 820.0, "timestamp": now + 4},
    )
    assert r_res.status_code == 201
    assert r_res.json()["alert"]["status"] == "resolved"
    assert len(client.get("/api/alerts?status=active").json()["alerts"]) == 0
    assert len(client.get("/api/alerts?status=resolved").json()["alerts"]) == 1


def test_threshold_validation_and_reevaluation(client: TestClient):
    # Invalid bounds: crit_high < warn_high
    bad = client.put(
        "/api/thresholds/temperature",
        json={"warn_high": 28.0, "crit_high": 25.0, "eval_mode": "raw", "window_seconds": 60},
    )
    assert bad.status_code == 422

    # Trigger alert then disable rule => alert auto-resolves
    client.put(
        "/api/thresholds/pm25",
        json={"warn_high": 20.0, "crit_high": 40.0, "eval_mode": "raw", "window_seconds": 60, "enabled": True},
    )
    client.post("/api/readings", json={"station_id": "warehouse-a", "metric": "pm25", "value": 30.0})
    assert len(client.get("/api/alerts?status=active").json()["alerts"]) == 1

    client.put(
        "/api/thresholds/pm25",
        json={"warn_high": 20.0, "crit_high": 40.0, "eval_mode": "raw", "window_seconds": 60, "enabled": False},
    )
    assert len(client.get("/api/alerts?status=active").json()["alerts"]) == 0


def test_series_and_csv_export_and_simulator_toggle(client: TestClient):
    now = time.time()
    for i in range(6):
        client.post(
            "/api/readings",
            json={
                "station_id": "lab-north",
                "metric": "humidity",
                "value": 40.0 + i * 2.0,
                "timestamp": now - (5 - i) * 15,
            },
        )
    series = client.get(
        "/api/series?station_id=lab-north&metric=humidity&window_seconds=60&range_seconds=120"
    )
    assert series.status_code == 200
    pts = series.json()["points"]
    assert len(pts) == 6
    assert pts[-1]["rolling_avg"] > pts[0]["rolling_avg"]

    csv_resp = client.get("/api/readings/export?station_id=lab-north&metric=humidity")
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]
    lines = csv_resp.text.strip().splitlines()
    assert lines[0].startswith("id,timestamp_utc,unix_ts,station_id,metric,value,unit")
    assert len(lines) == 7

    sim = client.post("/api/simulator", json={"running": True, "interval_seconds": 1.5})
    assert sim.status_code == 200
    assert sim.json()["running"] is True
    assert sim.json()["interval_seconds"] == 1.5


def test_auto_registers_new_station_and_broadcaster(client: TestClient):
    resp = client.post(
        "/api/readings",
        json={
            "station_id": "rooftop-2",
            "station_name": "Rooftop 2",
            "metric": "temperature",
            "value": 19.5,
        },
    )
    assert resp.status_code == 201
    stations = client.get("/api/meta").json()["stations"]
    assert any(s["id"] == "rooftop-2" and s["name"] == "Rooftop 2" for s in stations)

    # Verify broadcaster queue receives published events
    broadcaster = client.app.state.broadcaster
    q = broadcaster.subscribe()
    try:
        client.post(
            "/api/readings",
            json={"station_id": "rooftop-2", "metric": "temperature", "value": 20.1},
        )
        event_name, raw = q.get_nowait()
        assert event_name == "reading"
        payload = json.loads(raw)
        assert payload["station_id"] == "rooftop-2"
        assert payload["value"] == 20.1
    finally:
        broadcaster.unsubscribe(q)
