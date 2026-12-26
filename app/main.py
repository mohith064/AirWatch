"""FastAPI application entrypoint, REST API, SSE stream, and static UI serving."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from app.config import ALLOWED_WINDOWS, METRIC_SPECS, WINDOW_LABELS, load_settings
from app.db import Database
from app.models import (
    AlertAckIn,
    BatchReadingsIn,
    ReadingIn,
    SimulatorUpdateIn,
    ThresholdUpdateIn,
)
from app.service import EventBroadcaster, IngestionService, enrich_alert, enrich_threshold
from app.simulator import SensorSimulator

STATIC_DIR = Path(__file__).resolve().parent / "static"


def _csv_safe(value: object) -> str:
    text = str(value)
    if text and text[0] in {"=", "+", "-", "@", "\t", "\r"}:
        return "'" + text
    return text


def create_app(*, db_path: Path | str | None = None, enable_simulator: bool | None = None, seed_history_seconds: int | None = None) -> FastAPI:
    settings = load_settings()
    resolved_db = settings.db_path if db_path is None else db_path
    resolved_sim = settings.enable_simulator if enable_simulator is None else enable_simulator
    resolved_seed = settings.seed_history_seconds if seed_history_seconds is None else seed_history_seconds

    db = Database(resolved_db)
    broadcaster = EventBroadcaster()
    service = IngestionService(db, broadcaster)
    simulator = SensorSimulator(
        service,
        interval_seconds=settings.simulator_interval_seconds,
        enabled=resolved_sim,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if resolved_sim and resolved_seed > 0:
            simulator.seed_history(seconds=resolved_seed, step_seconds=3.0)
        simulator.start()
        try:
            yield
        finally:
            await simulator.stop()
            db.close()

    app = FastAPI(
        title="AirWatch Sensor Monitor",
        version="0.1.0",
        description="Continuous sensor ingestion with rolling averages and threshold alerts.",
        lifespan=lifespan,
    )

    app.state.db = db
    app.state.broadcaster = broadcaster
    app.state.service = service
    app.state.simulator = simulator

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    def serve_index() -> FileResponse:
        return FileResponse(str(STATIC_DIR / "index.html"))

    @app.get("/favicon.ico", include_in_schema=False)
    def favicon() -> StreamingResponse:
        return StreamingResponse(iter([]), status_code=204)

    @app.get("/api/health")
    def health() -> dict[str, object]:
        return {
            "status": "ok",
            "simulator_running": simulator.running,
            "timestamp": time.time(),
        }

    @app.get("/api/meta")
    def get_meta() -> dict[str, object]:
        return {
            "stations": db.list_stations(),
            "metrics": [
                {
                    "key": spec.key,
                    "label": spec.label,
                    "unit": spec.unit,
                    "decimals": spec.decimals,
                    "min_plausible": spec.min_plausible,
                    "max_plausible": spec.max_plausible,
                }
                for spec in METRIC_SPECS.values()
            ],
            "windows": [
                {"seconds": w, "label": WINDOW_LABELS[w]} for w in ALLOWED_WINDOWS
            ],
            "default_window_seconds": settings.default_window_seconds,
            "simulator": {
                "running": simulator.running,
                "interval_seconds": simulator.interval_seconds,
            },
        }

    @app.post("/api/readings", status_code=201)
    def ingest_reading(payload: ReadingIn) -> dict[str, object]:
        result = service.ingest(payload, broadcast=True)
        alert_info = result["alert_event"][1] if result["alert_event"] else None
        return {"reading": result["reading"], "alert": alert_info}

    @app.post("/api/readings/batch", status_code=201)
    def ingest_batch(payload: BatchReadingsIn) -> dict[str, object]:
        ordered = sorted(
            payload.readings,
            key=lambda r: float("inf") if r.timestamp is None else r.timestamp,
        )
        ingested = []
        alerts = []
        for item in ordered:
            res = service.ingest(item, broadcast=True)
            ingested.append(res["reading"])
            if res["alert_event"]:
                alerts.append(res["alert_event"][1])
        return {"count": len(ingested), "readings": ingested, "alerts": alerts}

    @app.get("/api/summary")
    def get_summary(
        station_id: str = Query(default="lab-north"),
        window_seconds: int = Query(default=60),
    ) -> dict[str, object]:
        if window_seconds not in ALLOWED_WINDOWS:
            raise HTTPException(
                status_code=400,
                detail=f"window_seconds must be one of {list(ALLOWED_WINDOWS)}",
            )
        stations = db.list_stations()
        if not any(s["id"] == station_id for s in stations):
            raise HTTPException(status_code=404, detail=f"Unknown station '{station_id}'")
        return {
            "station_id": station_id,
            "window_seconds": window_seconds,
            "window_label": WINDOW_LABELS[window_seconds],
            "metrics": service.get_summary(station_id, window_seconds),
        }

    @app.get("/api/series")
    def get_series(
        station_id: str = Query(default="lab-north"),
        metric: str = Query(default="temperature"),
        window_seconds: int = Query(default=60),
        range_seconds: int = Query(default=300, ge=30, le=86400),
        limit: int = Query(default=240, ge=10, le=1000),
    ) -> dict[str, object]:
        if metric not in METRIC_SPECS:
            raise HTTPException(status_code=400, detail=f"Unknown metric '{metric}'")
        if window_seconds not in ALLOWED_WINDOWS:
            raise HTTPException(
                status_code=400,
                detail=f"window_seconds must be one of {list(ALLOWED_WINDOWS)}",
            )
        points = service.get_series(
            station_id=station_id,
            metric=metric,
            window_seconds=window_seconds,
            range_seconds=range_seconds,
            limit=limit,
        )
        return {
            "station_id": station_id,
            "metric": metric,
            "unit": METRIC_SPECS[metric].unit,
            "window_seconds": window_seconds,
            "range_seconds": range_seconds,
            "points": points,
        }

    @app.get("/api/readings")
    def list_readings(
        station_id: str | None = Query(default=None),
        metric: str | None = Query(default=None),
        limit: int = Query(default=40, ge=1, le=500),
    ) -> dict[str, object]:
        if metric is not None and metric not in METRIC_SPECS:
            raise HTTPException(status_code=400, detail=f"Unknown metric '{metric}'")
        rows = db.get_recent_readings(station_id=station_id, metric=metric, limit=limit)
        items = [
            {
                **r,
                "unit": METRIC_SPECS[r["metric"]].unit,
                "label": METRIC_SPECS[r["metric"]].label,
            }
            for r in rows
        ]
        return {"readings": items}

    @app.get("/api/readings/export")
    def export_readings_csv(
        station_id: str | None = Query(default=None),
        metric: str | None = Query(default=None),
        limit: int = Query(default=1000, ge=1, le=10000),
    ) -> StreamingResponse:
        if metric is not None and metric not in METRIC_SPECS:
            raise HTTPException(status_code=400, detail=f"Unknown metric '{metric}'")
        rows = db.get_recent_readings(station_id=station_id, metric=metric, limit=limit)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["id", "timestamp_utc", "unix_ts", "station_id", "metric", "value", "unit"])
        for row in rows:
            iso = datetime.fromtimestamp(row["timestamp"], tz=timezone.utc).isoformat()
            unit = METRIC_SPECS[row["metric"]].unit
            writer.writerow(
                [
                    row["id"],
                    iso,
                    f"{row['timestamp']:.3f}",
                    _csv_safe(row["station_id"]),
                    _csv_safe(row["metric"]),
                    row["value"],
                    _csv_safe(unit),
                ]
            )
        buf.seek(0)
        filename = f"airwatch-readings-{station_id or 'all'}.csv"
        return StreamingResponse(
            iter([buf.getvalue()]),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    @app.get("/api/thresholds")
    def get_thresholds() -> dict[str, object]:
        rows = db.list_thresholds()
        return {"thresholds": [enrich_threshold(r) for r in rows]}

    @app.put("/api/thresholds/{metric}")
    def update_threshold(metric: str, payload: ThresholdUpdateIn) -> dict[str, object]:
        if metric not in METRIC_SPECS:
            raise HTTPException(status_code=404, detail=f"Unknown metric '{metric}'")
        updated = db.update_threshold(
            metric,
            warn_low=payload.warn_low,
            crit_low=payload.crit_low,
            warn_high=payload.warn_high,
            crit_high=payload.crit_high,
            hysteresis=payload.hysteresis,
            eval_mode=payload.eval_mode,
            window_seconds=payload.window_seconds,
            enabled=payload.enabled,
        )
        enriched = enrich_threshold(updated)
        broadcaster.publish("threshold_update", enriched)
        service.reevaluate_metric(metric)
        return {"threshold": enriched}

    @app.get("/api/alerts")
    def get_alerts(
        status: str = Query(default="all"),
        station_id: str | None = Query(default=None),
        limit: int = Query(default=60, ge=1, le=200),
    ) -> dict[str, object]:
        if status not in {"all", "active", "resolved"}:
            raise HTTPException(status_code=400, detail="status must be all, active, or resolved")
        filter_status = None if status == "all" else status
        rows = db.list_alerts(status=filter_status, station_id=station_id, limit=limit)
        return {"alerts": [enrich_alert(r) for r in rows]}

    @app.post("/api/alerts/{alert_id}/acknowledge")
    def acknowledge_alert(alert_id: int, payload: AlertAckIn | None = None) -> dict[str, object]:
        note = payload.note if payload else None
        updated = db.acknowledge_alert(alert_id, note=note)
        if updated is None:
            raise HTTPException(status_code=404, detail=f"Alert {alert_id} not found")
        enriched = enrich_alert(updated)
        broadcaster.publish("alert_update", enriched)
        return {"alert": enriched}

    @app.get("/api/simulator")
    def get_simulator_state() -> dict[str, object]:
        return {
            "running": simulator.running,
            "interval_seconds": simulator.interval_seconds,
        }

    @app.post("/api/simulator")
    def update_simulator_state(payload: SimulatorUpdateIn) -> dict[str, object]:
        simulator.set_running(payload.running, payload.interval_seconds)
        state = {
            "running": simulator.running,
            "interval_seconds": simulator.interval_seconds,
        }
        broadcaster.publish("simulator_update", state)
        return state

    @app.get("/api/stream")
    async def stream_events(request: Request) -> StreamingResponse:
        queue = broadcaster.subscribe()

        async def event_generator() -> AsyncIterator[str]:
            try:
                hello = json.dumps({"ts": time.time(), "simulator_running": simulator.running})
                yield f"event: connected\ndata: {hello}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        event_name, data = await asyncio.wait_for(queue.get(), timeout=15.0)
                        yield f"event: {event_name}\ndata: {data}\n\n"
                    except asyncio.TimeoutError:
                        yield f": keepalive {int(time.time())}\n\n"
            finally:
                broadcaster.unsubscribe(queue)

        return StreamingResponse(
            event_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return app


app = create_app()
