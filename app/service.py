"""Core ingestion service, rolling evaluation, alert lifecycle, and SSE broadcaster."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from app.alerts import (
    SEVERITY_RANK,
    ThresholdRule,
    evaluate_threshold,
    format_alert_message,
    should_resolve_alert,
)
from app.config import METRIC_SPECS
from app.db import Database
from app.models import ReadingIn
from app.rolling import annotate_rolling_series, compute_rolling_summary


def row_to_rule(row: dict[str, Any]) -> ThresholdRule:
    return ThresholdRule(
        metric=row["metric"],
        warn_low=row["warn_low"],
        crit_low=row["crit_low"],
        warn_high=row["warn_high"],
        crit_high=row["crit_high"],
        hysteresis=float(row["hysteresis"] or 0.0),
        eval_mode=row["eval_mode"],
        window_seconds=int(row["window_seconds"]),
        enabled=bool(row["enabled"]),
    )


def enrich_threshold(row: dict[str, Any]) -> dict[str, Any]:
    spec = METRIC_SPECS[row["metric"]]
    return {
        "metric": row["metric"],
        "label": spec.label,
        "unit": spec.unit,
        "decimals": spec.decimals,
        "warn_low": row["warn_low"],
        "crit_low": row["crit_low"],
        "warn_high": row["warn_high"],
        "crit_high": row["crit_high"],
        "hysteresis": float(row["hysteresis"] or 0.0),
        "eval_mode": row["eval_mode"],
        "window_seconds": int(row["window_seconds"]),
        "enabled": bool(row["enabled"]),
        "updated_at": float(row["updated_at"]),
    }


def enrich_alert(row: dict[str, Any]) -> dict[str, Any]:
    spec = METRIC_SPECS[row["metric"]]
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "station_name": row["station_name"],
        "metric": row["metric"],
        "metric_label": spec.label,
        "unit": spec.unit,
        "severity": row["severity"],
        "direction": row["direction"],
        "eval_mode": row["eval_mode"],
        "window_seconds": int(row["window_seconds"]),
        "triggered_value": float(row["triggered_value"]),
        "latest_value": float(row["latest_value"]),
        "threshold_value": float(row["threshold_value"]),
        "message": row["message"],
        "status": row["status"],
        "triggered_at": float(row["triggered_at"]),
        "updated_at": float(row["updated_at"]),
        "resolved_at": float(row["resolved_at"]) if row["resolved_at"] is not None else None,
        "acknowledged_at": (
            float(row["acknowledged_at"]) if row["acknowledged_at"] is not None else None
        ),
        "ack_note": row["ack_note"],
    }


class EventBroadcaster:
    """In-memory fan-out queue for Server-Sent Events clients."""

    def __init__(self, max_queue_size: int = 128) -> None:
        self._subscribers: set[asyncio.Queue[tuple[str, str]]] = set()
        self._max_queue_size = max_queue_size

    def subscribe(self) -> asyncio.Queue[tuple[str, str]]:
        queue: asyncio.Queue[tuple[str, str]] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[tuple[str, str]]) -> None:
        self._subscribers.discard(queue)

    def publish(self, event: str, payload: dict[str, Any]) -> None:
        if not self._subscribers:
            return
        data = json.dumps(payload, separators=(",", ":"))
        for queue in list(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait((event, data))
            except asyncio.QueueFull:
                pass


class IngestionService:
    def __init__(self, db: Database, broadcaster: EventBroadcaster) -> None:
        self.db = db
        self.broadcaster = broadcaster

    def ingest(self, item: ReadingIn, *, broadcast: bool = True) -> dict[str, Any]:
        ts = time.time() if item.timestamp is None else float(item.timestamp)
        station = self.db.ensure_station(item.station_id, item.station_name)
        reading_id = self.db.insert_reading(item.station_id, item.metric, item.value, ts)

        rule_row = self.db.get_threshold(item.metric)
        assert rule_row is not None
        rule = row_to_rule(rule_row)

        window_samples = self.db.get_samples_between(
            item.station_id, item.metric, ts - rule.window_seconds, ts
        )
        summary = compute_rolling_summary(window_samples, rule.window_seconds, now_ts=ts)
        rolling_avg = summary.rolling_avg if summary.rolling_avg is not None else item.value

        measured_value = rolling_avg if rule.eval_mode == "rolling_avg" else item.value
        alert_event, severity = self._evaluate_alert(
            station_id=item.station_id,
            station_name=station["name"],
            metric=item.metric,
            measured_value=measured_value,
            rule=rule,
            ts=ts,
        )

        spec = METRIC_SPECS[item.metric]
        reading_payload = {
            "id": reading_id,
            "station_id": item.station_id,
            "metric": item.metric,
            "value": round(item.value, spec.decimals + 1),
            "unit": spec.unit,
            "timestamp": ts,
            "rolling_avg": round(rolling_avg, spec.decimals + 2),
            "status": severity,
        }

        if broadcast:
            self.broadcaster.publish("reading", reading_payload)
            if alert_event is not None:
                event_name, alert_data = alert_event
                self.broadcaster.publish(event_name, alert_data)

        return {"reading": reading_payload, "alert_event": alert_event}

    def _evaluate_alert(
        self,
        *,
        station_id: str,
        station_name: str,
        metric: str,
        measured_value: float,
        rule: ThresholdRule,
        ts: float,
    ) -> tuple[tuple[str, dict[str, Any]] | None, str]:
        result = evaluate_threshold(measured_value, rule)
        open_alert = self.db.get_open_alert(station_id, metric)

        if result.severity != "normal" and result.direction is not None and result.threshold_value is not None:
            message = format_alert_message(
                station_name=station_name,
                metric=metric,
                severity=result.severity,
                direction=result.direction,
                eval_mode=rule.eval_mode,
                window_seconds=rule.window_seconds,
                value=measured_value,
                threshold_value=result.threshold_value,
            )
            if open_alert is None:
                created = self.db.create_alert(
                    station_id=station_id,
                    metric=metric,
                    severity=result.severity,
                    direction=result.direction,
                    eval_mode=rule.eval_mode,
                    window_seconds=rule.window_seconds,
                    triggered_value=measured_value,
                    threshold_value=result.threshold_value,
                    message=message,
                    ts=ts,
                )
                return ("alert", enrich_alert(created)), result.severity

            prev_rank = SEVERITY_RANK.get(open_alert["severity"], 0)
            new_rank = SEVERITY_RANK.get(result.severity, 0)
            should_broadcast_update = (
                new_rank != prev_rank or open_alert["direction"] != result.direction
            )
            updated = self.db.update_alert_state(
                open_alert["id"],
                severity=result.severity,
                direction=result.direction,
                latest_value=measured_value,
                threshold_value=result.threshold_value,
                message=message,
                ts=ts,
            )
            event = ("alert_update", enrich_alert(updated)) if should_broadcast_update else None
            return event, result.severity

        # Currently within normal band — check whether an active alert can resolve with hysteresis.
        if open_alert is not None:
            if should_resolve_alert(measured_value, rule, open_alert["direction"]):
                resolved = self.db.resolve_alert(
                    open_alert["id"], latest_value=measured_value, ts=ts
                )
                return ("alert_update", enrich_alert(resolved)), "normal"
            # Stay active inside hysteresis band, updating latest observed value.
            updated = self.db.update_alert_state(
                open_alert["id"],
                severity=open_alert["severity"],
                direction=open_alert["direction"],
                latest_value=measured_value,
                threshold_value=open_alert["threshold_value"],
                message=open_alert["message"],
                ts=ts,
            )
            return None, open_alert["severity"]

        return None, "normal"

    def reevaluate_metric(self, metric: str) -> list[dict[str, Any]]:
        """Re-evaluate active alerts across all stations when a threshold rule changes."""
        rule_row = self.db.get_threshold(metric)
        if rule_row is None:
            return []
        rule = row_to_rule(rule_row)
        updates: list[dict[str, Any]] = []
        now = time.time()
        for station in self.db.list_stations():
            latest = self.db.get_latest_sample(station["id"], metric)
            if latest is None:
                continue
            window_samples = self.db.get_samples_between(
                station["id"], metric, latest.timestamp - rule.window_seconds, latest.timestamp
            )
            summary = compute_rolling_summary(
                window_samples, rule.window_seconds, now_ts=latest.timestamp
            )
            measured = (
                summary.rolling_avg
                if rule.eval_mode == "rolling_avg" and summary.rolling_avg is not None
                else latest.value
            )
            event, _ = self._evaluate_alert(
                station_id=station["id"],
                station_name=station["name"],
                metric=metric,
                measured_value=measured,
                rule=rule,
                ts=now,
            )
            if event is not None:
                event_name, payload = event
                self.broadcaster.publish(event_name, payload)
                updates.append(payload)
        return updates

    def get_summary(self, station_id: str, window_seconds: int) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for key, spec in METRIC_SPECS.items():
            rule_row = self.db.get_threshold(key)
            assert rule_row is not None
            rule = row_to_rule(rule_row)
            latest = self.db.get_latest_sample(station_id, key)
            open_alert = self.db.get_open_alert(station_id, key)

            if latest is None:
                results.append(
                    {
                        "metric": key,
                        "label": spec.label,
                        "unit": spec.unit,
                        "decimals": spec.decimals,
                        "latest_value": None,
                        "latest_timestamp": None,
                        "rolling_avg": None,
                        "rolling_min": None,
                        "rolling_max": None,
                        "sample_count": 0,
                        "delta_from_avg": None,
                        "trend": "none",
                        "status": "normal",
                        "window_seconds": window_seconds,
                        "active_alert_id": open_alert["id"] if open_alert else None,
                        "warn_low": rule.warn_low,
                        "crit_low": rule.crit_low,
                        "warn_high": rule.warn_high,
                        "crit_high": rule.crit_high,
                        "eval_mode": rule.eval_mode,
                    }
                )
                continue

            samples = self.db.get_samples_between(
                station_id, key, latest.timestamp - window_seconds, latest.timestamp
            )
            summary = compute_rolling_summary(samples, window_seconds, now_ts=latest.timestamp)
            if open_alert is not None:
                status = open_alert["severity"]
            else:
                eval_val = (
                    summary.rolling_avg
                    if rule.eval_mode == "rolling_avg" and summary.rolling_avg is not None
                    else latest.value
                )
                status = evaluate_threshold(eval_val, rule).severity

            results.append(
                {
                    "metric": key,
                    "label": spec.label,
                    "unit": spec.unit,
                    "decimals": spec.decimals,
                    "latest_value": summary.latest_value,
                    "latest_timestamp": summary.latest_timestamp,
                    "rolling_avg": summary.rolling_avg,
                    "rolling_min": summary.rolling_min,
                    "rolling_max": summary.rolling_max,
                    "sample_count": summary.sample_count,
                    "delta_from_avg": summary.delta_from_avg,
                    "trend": summary.trend,
                    "status": status,
                    "window_seconds": window_seconds,
                    "active_alert_id": open_alert["id"] if open_alert else None,
                    "warn_low": rule.warn_low,
                    "crit_low": rule.crit_low,
                    "warn_high": rule.warn_high,
                    "crit_high": rule.crit_high,
                    "eval_mode": rule.eval_mode,
                }
            )
        return results

    def get_series(
        self,
        *,
        station_id: str,
        metric: str,
        window_seconds: int,
        range_seconds: int,
        limit: int = 300,
    ) -> list[dict[str, Any]]:
        latest = self.db.get_latest_sample(station_id, metric)
        if latest is None:
            return []
        end_ts = latest.timestamp
        # Fetch an extra window buffer before range start so leading rolling averages are accurate.
        display_start = end_ts - range_seconds
        fetch_start = display_start - window_seconds
        samples = self.db.get_samples_between(station_id, metric, fetch_start, end_ts)
        annotated = annotate_rolling_series(samples, window_seconds)
        rule_row = self.db.get_threshold(metric)
        assert rule_row is not None
        rule = row_to_rule(rule_row)
        spec = METRIC_SPECS[metric]

        points: list[dict[str, Any]] = []
        for sample, avg in annotated:
            if sample.timestamp < display_start:
                continue
            eval_val = avg if rule.eval_mode == "rolling_avg" else sample.value
            sev = evaluate_threshold(eval_val, rule).severity
            points.append(
                {
                    "id": sample.id,
                    "station_id": station_id,
                    "metric": metric,
                    "value": round(sample.value, spec.decimals + 1),
                    "unit": spec.unit,
                    "timestamp": sample.timestamp,
                    "rolling_avg": round(avg, spec.decimals + 2),
                    "status": sev,
                }
            )
        if len(points) > limit:
            points = points[-limit:]
        return points
