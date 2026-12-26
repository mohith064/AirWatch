"""SQLite persistence layer with WAL mode and indexed time-series queries."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from app.config import DEFAULT_STATIONS, METRIC_SPECS
from app.rolling import SamplePoint


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS stations (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    location TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    timestamp REAL NOT NULL,
    FOREIGN KEY (station_id) REFERENCES stations (id)
);

CREATE INDEX IF NOT EXISTS idx_readings_station_metric_ts
    ON readings (station_id, metric, timestamp DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_readings_ts
    ON readings (timestamp DESC);

CREATE TABLE IF NOT EXISTS thresholds (
    metric TEXT PRIMARY KEY,
    warn_low REAL,
    crit_low REAL,
    warn_high REAL,
    crit_high REAL,
    hysteresis REAL NOT NULL DEFAULT 0.0,
    eval_mode TEXT NOT NULL DEFAULT 'rolling_avg',
    window_seconds INTEGER NOT NULL DEFAULT 60,
    enabled INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    severity TEXT NOT NULL,
    direction TEXT NOT NULL,
    eval_mode TEXT NOT NULL,
    window_seconds INTEGER NOT NULL,
    triggered_value REAL NOT NULL,
    latest_value REAL NOT NULL,
    threshold_value REAL NOT NULL,
    message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    triggered_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    resolved_at REAL,
    acknowledged_at REAL,
    ack_note TEXT,
    FOREIGN KEY (station_id) REFERENCES stations (id)
);

CREATE INDEX IF NOT EXISTS idx_alerts_status_ts
    ON alerts (status, triggered_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_station_metric_status
    ON alerts (station_id, metric, status);
"""


class Database:
    def __init__(self, db_path: Path | str) -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.executescript(SCHEMA_SQL)
            self._seed_defaults()

    def _seed_defaults(self) -> None:
        now = time.time()
        for station in DEFAULT_STATIONS:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO stations (id, name, location, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (station.id, station.name, station.location, now),
            )
        for spec in METRIC_SPECS.values():
            self._conn.execute(
                """
                INSERT OR IGNORE INTO thresholds (
                    metric, warn_low, crit_low, warn_high, crit_high,
                    hysteresis, eval_mode, window_seconds, enabled, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'rolling_avg', 60, 1, ?)
                """,
                (
                    spec.key,
                    spec.default_warn_low,
                    spec.default_crit_low,
                    spec.default_warn_high,
                    spec.default_crit_high,
                    spec.default_hysteresis,
                    now,
                ),
            )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def ensure_station(self, station_id: str, name: str | None = None) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT id, name, location, created_at FROM stations WHERE id = ?",
                (station_id,),
            ).fetchone()
            if row is not None:
                return dict(row)
            display_name = (name or station_id.replace("-", " ").replace("_", " ").title()).strip()
            now = time.time()
            self._conn.execute(
                "INSERT INTO stations (id, name, location, created_at) VALUES (?, ?, '', ?)",
                (station_id, display_name, now),
            )
            self._conn.commit()
            return {"id": station_id, "name": display_name, "location": "", "created_at": now}

    def list_stations(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, name, location, created_at FROM stations ORDER BY created_at ASC, id ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def has_readings(self) -> bool:
        with self._lock:
            row = self._conn.execute("SELECT 1 FROM readings LIMIT 1").fetchone()
            return row is not None

    def insert_reading(
        self, station_id: str, metric: str, value: float, timestamp: float
    ) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO readings (station_id, metric, value, timestamp) VALUES (?, ?, ?, ?)",
                (station_id, metric, value, timestamp),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def insert_readings_bulk(
        self, rows: list[tuple[str, str, float, float]]
    ) -> None:
        if not rows:
            return
        with self._lock:
            self._conn.executemany(
                "INSERT INTO readings (station_id, metric, value, timestamp) VALUES (?, ?, ?, ?)",
                rows,
            )
            self._conn.commit()

    def get_samples_between(
        self, station_id: str, metric: str, start_ts: float, end_ts: float
    ) -> list[SamplePoint]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id, timestamp, value
                FROM readings
                WHERE station_id = ? AND metric = ? AND timestamp >= ? AND timestamp <= ?
                ORDER BY timestamp ASC, id ASC
                """,
                (station_id, metric, start_ts, end_ts),
            ).fetchall()
            return [SamplePoint(id=r["id"], timestamp=r["timestamp"], value=r["value"]) for r in rows]

    def get_latest_sample(self, station_id: str, metric: str) -> SamplePoint | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT id, timestamp, value
                FROM readings
                WHERE station_id = ? AND metric = ?
                ORDER BY timestamp DESC, id DESC
                LIMIT 1
                """,
                (station_id, metric),
            ).fetchone()
            if row is None:
                return None
            return SamplePoint(id=row["id"], timestamp=row["timestamp"], value=row["value"])

    def get_recent_readings(
        self,
        station_id: str | None = None,
        metric: str | None = None,
        since_ts: float | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if station_id:
            clauses.append("station_id = ?")
            params.append(station_id)
        if metric:
            clauses.append("metric = ?")
            params.append(metric)
        if since_ts is not None:
            clauses.append("timestamp >= ?")
            params.append(since_ts)

        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT id, station_id, metric, value, timestamp
                FROM readings
                {where}
                ORDER BY timestamp DESC, id DESC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return [dict(r) for r in rows]

    def prune_old_readings(self, older_than_ts: float) -> int:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM readings WHERE timestamp < ?", (older_than_ts,)
            )
            self._conn.commit()
            return int(cur.rowcount)

    def get_threshold(self, metric: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM thresholds WHERE metric = ?", (metric,)
            ).fetchone()
            return dict(row) if row is not None else None

    def list_thresholds(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM thresholds ORDER BY rowid ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def update_threshold(
        self,
        metric: str,
        *,
        warn_low: float | None,
        crit_low: float | None,
        warn_high: float | None,
        crit_high: float | None,
        hysteresis: float,
        eval_mode: str,
        window_seconds: int,
        enabled: bool,
    ) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE thresholds
                SET warn_low = ?, crit_low = ?, warn_high = ?, crit_high = ?,
                    hysteresis = ?, eval_mode = ?, window_seconds = ?, enabled = ?, updated_at = ?
                WHERE metric = ?
                """,
                (
                    warn_low,
                    crit_low,
                    warn_high,
                    crit_high,
                    hysteresis,
                    eval_mode,
                    window_seconds,
                    1 if enabled else 0,
                    now,
                    metric,
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM thresholds WHERE metric = ?", (metric,)
            ).fetchone()
            return dict(row)

    def get_open_alert(self, station_id: str, metric: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT a.*, s.name AS station_name
                FROM alerts a
                JOIN stations s ON s.id = a.station_id
                WHERE a.station_id = ? AND a.metric = ? AND a.status = 'active'
                ORDER BY a.triggered_at DESC
                LIMIT 1
                """,
                (station_id, metric),
            ).fetchone()
            return dict(row) if row is not None else None

    def get_alert(self, alert_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT a.*, s.name AS station_name
                FROM alerts a
                JOIN stations s ON s.id = a.station_id
                WHERE a.id = ?
                """,
                (alert_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def create_alert(
        self,
        *,
        station_id: str,
        metric: str,
        severity: str,
        direction: str,
        eval_mode: str,
        window_seconds: int,
        triggered_value: float,
        threshold_value: float,
        message: str,
        ts: float,
    ) -> dict[str, Any]:
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO alerts (
                    station_id, metric, severity, direction, eval_mode, window_seconds,
                    triggered_value, latest_value, threshold_value, message,
                    status, triggered_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)
                """,
                (
                    station_id,
                    metric,
                    severity,
                    direction,
                    eval_mode,
                    window_seconds,
                    triggered_value,
                    triggered_value,
                    threshold_value,
                    message,
                    ts,
                    ts,
                ),
            )
            self._conn.commit()
            return self.get_alert(int(cur.lastrowid))  # type: ignore[return-value]

    def update_alert_state(
        self,
        alert_id: int,
        *,
        severity: str,
        direction: str,
        latest_value: float,
        threshold_value: float,
        message: str,
        ts: float,
    ) -> dict[str, Any]:
        with self._lock:
            self._conn.execute(
                """
                UPDATE alerts
                SET severity = ?, direction = ?, latest_value = ?, threshold_value = ?,
                    message = ?, updated_at = ?
                WHERE id = ?
                """,
                (severity, direction, latest_value, threshold_value, message, ts, alert_id),
            )
            self._conn.commit()
            return self.get_alert(alert_id)  # type: ignore[return-value]

    def resolve_alert(
        self, alert_id: int, *, latest_value: float, ts: float
    ) -> dict[str, Any]:
        with self._lock:
            self._conn.execute(
                """
                UPDATE alerts
                SET status = 'resolved', latest_value = ?, resolved_at = ?, updated_at = ?
                WHERE id = ?
                """,
                (latest_value, ts, ts, alert_id),
            )
            self._conn.commit()
            return self.get_alert(alert_id)  # type: ignore[return-value]

    def acknowledge_alert(
        self, alert_id: int, *, note: str | None = None, ts: float | None = None
    ) -> dict[str, Any] | None:
        now = time.time() if ts is None else ts
        cleaned_note = note.strip() if note and note.strip() else None
        with self._lock:
            existing = self.get_alert(alert_id)
            if existing is None:
                return None
            self._conn.execute(
                """
                UPDATE alerts
                SET acknowledged_at = COALESCE(acknowledged_at, ?),
                    ack_note = COALESCE(?, ack_note),
                    updated_at = ?
                WHERE id = ?
                """,
                (now, cleaned_note, now, alert_id),
            )
            self._conn.commit()
            return self.get_alert(alert_id)

    def list_alerts(
        self,
        *,
        status: str | None = None,
        station_id: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status in {"active", "resolved"}:
            clauses.append("a.status = ?")
            params.append(status)
        if station_id:
            clauses.append("a.station_id = ?")
            params.append(station_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT a.*, s.name AS station_name
                FROM alerts a
                JOIN stations s ON s.id = a.station_id
                {where}
                ORDER BY
                    CASE WHEN a.status = 'active' THEN 0 ELSE 1 END,
                    a.triggered_at DESC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return [dict(r) for r in rows]
