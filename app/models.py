"""Pydantic request and response schemas."""

from __future__ import annotations

import math
import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from app.config import ALLOWED_WINDOWS, METRIC_SPECS

STATION_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{1,39}$")

Severity = Literal["normal", "warning", "critical"]
EvalMode = Literal["rolling_avg", "raw"]
AlertStatus = Literal["active", "resolved"]


class ReadingIn(BaseModel):
    station_id: str = Field(..., examples=["lab-north"])
    metric: str = Field(..., examples=["temperature"])
    value: float = Field(..., examples=[23.4])
    timestamp: float | None = Field(
        default=None,
        description="Unix timestamp in seconds (UTC). Defaults to server receive time.",
    )
    station_name: str | None = Field(
        default=None,
        max_length=60,
        description="Optional display name when registering a new station.",
    )

    @field_validator("station_id")
    @classmethod
    def validate_station_id(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if not STATION_ID_PATTERN.match(cleaned):
            raise ValueError(
                "station_id must be 2-40 characters using lowercase letters, digits, '-' or '_'"
            )
        return cleaned

    @field_validator("metric")
    @classmethod
    def validate_metric(cls, value: str) -> str:
        cleaned = value.strip().lower()
        if cleaned not in METRIC_SPECS:
            allowed = ", ".join(METRIC_SPECS.keys())
            raise ValueError(f"Unsupported metric '{cleaned}'. Allowed: {allowed}")
        return cleaned

    @field_validator("value")
    @classmethod
    def validate_finite_value(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("value must be a finite number")
        return float(value)

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, value: float | None) -> float | None:
        if value is not None and not math.isfinite(value):
            raise ValueError("timestamp must be a finite Unix timestamp")
        if value is not None and value < 0:
            raise ValueError("timestamp cannot be negative")
        return value

    @model_validator(mode="after")
    def check_plausible_range(self) -> "ReadingIn":
        spec = METRIC_SPECS[self.metric]
        if self.value < spec.min_plausible or self.value > spec.max_plausible:
            raise ValueError(
                f"{spec.label} value {self.value} is outside valid range "
                f"[{spec.min_plausible}, {spec.max_plausible}] {spec.unit}"
            )
        return self


class BatchReadingsIn(BaseModel):
    readings: list[ReadingIn] = Field(..., min_length=1, max_length=200)


class ReadingOut(BaseModel):
    id: int
    station_id: str
    metric: str
    value: float
    unit: str
    timestamp: float
    rolling_avg: float | None = None
    status: Severity = "normal"


class ThresholdUpdateIn(BaseModel):
    warn_low: float | None = None
    crit_low: float | None = None
    warn_high: float | None = None
    crit_high: float | None = None
    hysteresis: float = Field(default=0.0, ge=0.0)
    eval_mode: EvalMode = "rolling_avg"
    window_seconds: int = 60
    enabled: bool = True

    @field_validator("window_seconds")
    @classmethod
    def validate_window(cls, value: int) -> int:
        if value not in ALLOWED_WINDOWS:
            raise ValueError(f"window_seconds must be one of {list(ALLOWED_WINDOWS)}")
        return value

    @model_validator(mode="after")
    def validate_bounds(self) -> "ThresholdUpdateIn":
        for name in ("warn_low", "crit_low", "warn_high", "crit_high", "hysteresis"):
            val = getattr(self, name)
            if val is not None and not math.isfinite(val):
                raise ValueError(f"{name} must be finite")

        if self.crit_low is not None and self.warn_low is not None:
            if self.crit_low > self.warn_low:
                raise ValueError("crit_low must be less than or equal to warn_low")

        if self.crit_high is not None and self.warn_high is not None:
            if self.crit_high < self.warn_high:
                raise ValueError("crit_high must be greater than or equal to warn_high")

        if self.warn_low is not None and self.warn_high is not None:
            if self.warn_low >= self.warn_high:
                raise ValueError("warn_low must be lower than warn_high")

        if self.crit_low is not None and self.crit_high is not None:
            if self.crit_low >= self.crit_high:
                raise ValueError("crit_low must be lower than crit_high")

        return self


class ThresholdOut(ThresholdUpdateIn):
    metric: str
    label: str
    unit: str
    decimals: int
    updated_at: float


class MetricSummaryOut(BaseModel):
    metric: str
    label: str
    unit: str
    decimals: int
    latest_value: float | None
    latest_timestamp: float | None
    rolling_avg: float | None
    rolling_min: float | None
    rolling_max: float | None
    sample_count: int
    delta_from_avg: float | None
    trend: Literal["rising", "falling", "steady", "none"]
    status: Severity
    window_seconds: int
    active_alert_id: int | None = None
    warn_low: float | None = None
    crit_low: float | None = None
    warn_high: float | None = None
    crit_high: float | None = None
    eval_mode: EvalMode = "rolling_avg"


class AlertOut(BaseModel):
    id: int
    station_id: str
    station_name: str
    metric: str
    metric_label: str
    unit: str
    severity: Literal["warning", "critical"]
    direction: Literal["high", "low"]
    eval_mode: EvalMode
    window_seconds: int
    triggered_value: float
    latest_value: float
    threshold_value: float
    message: str
    status: AlertStatus
    triggered_at: float
    updated_at: float
    resolved_at: float | None = None
    acknowledged_at: float | None = None
    ack_note: str | None = None


class AlertAckIn(BaseModel):
    note: str | None = Field(default=None, max_length=200)


class SimulatorUpdateIn(BaseModel):
    running: bool
    interval_seconds: float | None = Field(default=None, ge=0.5, le=60.0)
