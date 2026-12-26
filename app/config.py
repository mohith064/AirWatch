"""Application configuration and sensor definitions."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class MetricSpec:
    key: str
    label: str
    unit: str
    decimals: int
    min_plausible: float
    max_plausible: float
    default_warn_low: float | None
    default_crit_low: float | None
    default_warn_high: float | None
    default_crit_high: float | None
    default_hysteresis: float
    baseline: dict[str, float]
    noise: float


@dataclass(frozen=True)
class StationSpec:
    id: str
    name: str
    location: str


ALLOWED_WINDOWS: tuple[int, ...] = (30, 60, 300, 900, 3600)

WINDOW_LABELS: dict[int, str] = {
    30: "30s",
    60: "1m",
    300: "5m",
    900: "15m",
    3600: "1h",
}

DEFAULT_STATIONS: tuple[StationSpec, ...] = (
    StationSpec(id="lab-north", name="North Lab", location="Building 1, Floor 2"),
    StationSpec(id="warehouse-a", name="Warehouse A", location="East Wing, Bay 3"),
)

METRIC_SPECS: dict[str, MetricSpec] = {
    "temperature": MetricSpec(
        key="temperature",
        label="Temperature",
        unit="°C",
        decimals=1,
        min_plausible=-50.0,
        max_plausible=85.0,
        default_warn_low=15.0,
        default_crit_low=10.0,
        default_warn_high=26.5,
        default_crit_high=30.0,
        default_hysteresis=0.4,
        baseline={"lab-north": 22.6, "warehouse-a": 19.8},
        noise=0.45,
    ),
    "humidity": MetricSpec(
        key="humidity",
        label="Humidity",
        unit="%",
        decimals=1,
        min_plausible=0.0,
        max_plausible=100.0,
        default_warn_low=25.0,
        default_crit_low=18.0,
        default_warn_high=62.0,
        default_crit_high=75.0,
        default_hysteresis=1.5,
        baseline={"lab-north": 46.0, "warehouse-a": 54.0},
        noise=1.6,
    ),
    "pm25": MetricSpec(
        key="pm25",
        label="PM2.5",
        unit="µg/m³",
        decimals=1,
        min_plausible=0.0,
        max_plausible=1000.0,
        default_warn_low=None,
        default_crit_low=None,
        default_warn_high=25.0,
        default_crit_high=45.0,
        default_hysteresis=1.5,
        baseline={"lab-north": 11.5, "warehouse-a": 18.0},
        noise=2.1,
    ),
    "co2": MetricSpec(
        key="co2",
        label="CO₂",
        unit="ppm",
        decimals=0,
        min_plausible=250.0,
        max_plausible=10000.0,
        default_warn_low=None,
        default_crit_low=None,
        default_warn_high=950.0,
        default_crit_high=1300.0,
        default_hysteresis=35.0,
        baseline={"lab-north": 620.0, "warehouse-a": 760.0},
        noise=32.0,
    ),
}


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    db_path: Path
    enable_simulator: bool
    simulator_interval_seconds: float
    default_window_seconds: int
    retention_hours: int
    seed_history_seconds: int


def load_settings() -> Settings:
    base_dir = Path(__file__).resolve().parent.parent
    db_path = Path(os.getenv("DB_PATH", str(base_dir / "airwatch.db")))
    interval = float(os.getenv("SIMULATOR_INTERVAL_SECONDS", "2.0"))
    interval = max(0.5, min(interval, 60.0))
    default_window = int(os.getenv("DEFAULT_WINDOW_SECONDS", "60"))
    if default_window not in ALLOWED_WINDOWS:
        default_window = 60
    retention = max(1, int(os.getenv("RETENTION_HOURS", "24")))
    seed_seconds = max(0, int(os.getenv("SEED_HISTORY_SECONDS", "180")))
    return Settings(
        db_path=db_path,
        enable_simulator=_env_bool("ENABLE_SIMULATOR", True),
        simulator_interval_seconds=interval,
        default_window_seconds=default_window,
        retention_hours=retention,
        seed_history_seconds=seed_seconds,
    )
