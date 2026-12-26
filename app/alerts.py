"""Threshold evaluation with hysteresis and human-readable alert messaging."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from app.config import METRIC_SPECS, WINDOW_LABELS


@dataclass(frozen=True)
class ThresholdRule:
    metric: str
    warn_low: float | None
    crit_low: float | None
    warn_high: float | None
    crit_high: float | None
    hysteresis: float
    eval_mode: Literal["rolling_avg", "raw"]
    window_seconds: int
    enabled: bool


@dataclass(frozen=True)
class EvaluationResult:
    severity: Literal["normal", "warning", "critical"]
    direction: Literal["high", "low"] | None
    threshold_value: float | None


SEVERITY_RANK = {"normal": 0, "warning": 1, "critical": 2}


def evaluate_threshold(value: float, rule: ThresholdRule) -> EvaluationResult:
    """Evaluate a reading or rolling average against a threshold rule."""
    if not rule.enabled:
        return EvaluationResult(severity="normal", direction=None, threshold_value=None)

    # Critical bounds take priority over warning bounds.
    if rule.crit_high is not None and value >= rule.crit_high:
        return EvaluationResult("critical", "high", rule.crit_high)
    if rule.crit_low is not None and value <= rule.crit_low:
        return EvaluationResult("critical", "low", rule.crit_low)
    if rule.warn_high is not None and value >= rule.warn_high:
        return EvaluationResult("warning", "high", rule.warn_high)
    if rule.warn_low is not None and value <= rule.warn_low:
        return EvaluationResult("warning", "low", rule.warn_low)

    return EvaluationResult("normal", None, None)


def should_resolve_alert(
    value: float,
    rule: ThresholdRule,
    direction: Literal["high", "low"],
) -> bool:
    """Check whether value has cleared the warning threshold minus hysteresis margin."""
    if not rule.enabled:
        return True

    h = max(0.0, rule.hysteresis)

    if direction == "high":
        limit = rule.warn_high if rule.warn_high is not None else rule.crit_high
        if limit is None:
            return True
        return value < (limit - h)

    limit = rule.warn_low if rule.warn_low is not None else rule.crit_low
    if limit is None:
        return True
    return value > (limit + h)


def format_value(metric: str, value: float) -> str:
    spec = METRIC_SPECS[metric]
    formatted = f"{value:,.{spec.decimals}f}"
    return f"{formatted} {spec.unit}"


def format_alert_message(
    station_name: str,
    metric: str,
    severity: Literal["warning", "critical"],
    direction: Literal["high", "low"],
    eval_mode: Literal["rolling_avg", "raw"],
    window_seconds: int,
    value: float,
    threshold_value: float,
) -> str:
    """Build a clear, concise alert sentence for humans and screen readers."""
    spec = METRIC_SPECS[metric]
    val_text = format_value(metric, value)
    limit_text = format_value(metric, threshold_value)
    if eval_mode == "rolling_avg":
        wlabel = WINDOW_LABELS.get(window_seconds, f"{window_seconds}s")
        subject = f"{spec.label} {wlabel} avg"
    else:
        subject = f"{spec.label} reading"
    verb = "reached" if direction == "high" else "dropped to"
    bound = "limit" if direction == "high" else "minimum"
    return f"{station_name}: {subject} {verb} {val_text} ({severity} {bound}: {limit_text})."
