"""Background environmental sensor simulator for continuous demo ingestion."""

from __future__ import annotations

import asyncio
import math
import random
import time

from app.config import DEFAULT_STATIONS, METRIC_SPECS
from app.models import ReadingIn
from app.service import IngestionService


class SensorSimulator:
    """Generates realistic mean-reverting readings with occasional slow drift waves."""

    def __init__(
        self,
        service: IngestionService,
        *,
        interval_seconds: float = 2.0,
        enabled: bool = True,
    ) -> None:
        self.service = service
        self.interval_seconds = interval_seconds
        self.running = enabled
        self._task: asyncio.Task[None] | None = None
        self._tick = 0
        self._rng = random.Random(42)
        self._state: dict[tuple[str, str], float] = {}
        self._drift_remaining: dict[tuple[str, str], int] = {}
        self._drift_target: dict[tuple[str, str], float] = {}
        self._init_state()

    def _init_state(self) -> None:
        for station in DEFAULT_STATIONS:
            for key, spec in METRIC_SPECS.items():
                self._state[(station.id, key)] = spec.baseline.get(station.id, 0.0)
                self._drift_remaining[(station.id, key)] = 0
                self._drift_target[(station.id, key)] = 0.0

    def _next_value(self, station_id: str, metric: str) -> float:
        spec = METRIC_SPECS[metric]
        k = (station_id, metric)
        baseline = spec.baseline.get(station_id, 0.0)
        current = self._state[k]

        # Occasional mild excursion on CO2 or PM2.5 so threshold alerts happen naturally.
        if self._drift_remaining[k] > 0:
            self._drift_remaining[k] -= 1
            target = self._drift_target[k]
            step = (target - current) * 0.20
        else:
            if metric in {"co2", "pm25"} and self._rng.random() < 0.015:
                self._drift_remaining[k] = self._rng.randint(10, 18)
                if spec.default_warn_high is not None:
                    self._drift_target[k] = spec.default_warn_high * self._rng.uniform(1.04, 1.18)
                else:
                    self._drift_target[k] = baseline * 1.4
                step = (self._drift_target[k] - current) * 0.16
            else:
                wave = math.sin(self._tick / 28.0 + hash(station_id) % 5) * spec.noise * 0.45
                step = (baseline + wave - current) * 0.18

        jitter = self._rng.gauss(0.0, spec.noise * 0.55)
        nxt = current + step + jitter
        nxt = max(spec.min_plausible, min(spec.max_plausible, nxt))
        self._state[k] = nxt
        return round(nxt, spec.decimals + 1)

    def seed_history(self, seconds: int = 180, step_seconds: float = 3.0) -> int:
        """Backfill short recent history only when database has no readings yet."""
        if seconds <= 0 or self.service.db.has_readings():
            return 0
        now = time.time()
        steps = max(10, int(seconds / step_seconds))
        start = now - steps * step_seconds
        rows: list[tuple[str, str, float, float]] = []
        for idx in range(steps):
            self._tick += 1
            ts = start + idx * step_seconds
            for station in DEFAULT_STATIONS:
                for key in METRIC_SPECS:
                    val = self._next_value(station.id, key)
                    rows.append((station.id, key, val, ts))
        self.service.db.insert_readings_bulk(rows)
        return len(rows)

    def step_once(self, ts: float | None = None) -> int:
        now = time.time() if ts is None else ts
        self._tick += 1
        count = 0
        for station in DEFAULT_STATIONS:
            for key in METRIC_SPECS:
                val = self._next_value(station.id, key)
                self.service.ingest(
                    ReadingIn(station_id=station.id, metric=key, value=val, timestamp=now),
                    broadcast=True,
                )
                count += 1
        return count

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop(), name="sensor-simulator")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def set_running(self, running: bool, interval_seconds: float | None = None) -> None:
        self.running = running
        if interval_seconds is not None:
            self.interval_seconds = max(0.5, min(interval_seconds, 60.0))

    async def _loop(self) -> None:
        prune_counter = 0
        while True:
            try:
                if self.running:
                    self.step_once()
                    prune_counter += 1
                    if prune_counter >= 120:
                        prune_counter = 0
                        # Keep at least 24h by default without blocking the event loop noticeably.
                        self.service.db.prune_old_readings(time.time() - 86400)
            except Exception as exc:  # pragma: no cover - defensive runtime logging
                print(f"[simulator] error during tick: {exc}")
            await asyncio.sleep(self.interval_seconds)
