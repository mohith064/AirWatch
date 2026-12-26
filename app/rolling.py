"""Pure time-window rolling statistics helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class SamplePoint:
    id: int
    timestamp: float
    value: float


@dataclass(frozen=True)
class RollingSummary:
    latest_value: float | None
    latest_timestamp: float | None
    rolling_avg: float | None
    rolling_min: float | None
    rolling_max: float | None
    sample_count: int
    delta_from_avg: float | None
    trend: str


def compute_rolling_summary(
    samples: Sequence[SamplePoint],
    window_seconds: float,
    now_ts: float | None = None,
    trend_epsilon: float = 0.05,
) -> RollingSummary:
    """Compute rolling statistics over the inclusive time window ending at now_ts.

    If now_ts is omitted, the window ends at the latest sample timestamp.
    """
    if not samples:
        return RollingSummary(
            latest_value=None,
            latest_timestamp=None,
            rolling_avg=None,
            rolling_min=None,
            rolling_max=None,
            sample_count=0,
            delta_from_avg=None,
            trend="none",
        )

    ordered = sorted(samples, key=lambda s: (s.timestamp, s.id))
    latest = ordered[-1]
    end_ts = latest.timestamp if now_ts is None else now_ts
    start_ts = end_ts - window_seconds

    window_vals = [s.value for s in ordered if start_ts <= s.timestamp <= end_ts]
    if not window_vals:
        return RollingSummary(
            latest_value=latest.value,
            latest_timestamp=latest.timestamp,
            rolling_avg=None,
            rolling_min=None,
            rolling_max=None,
            sample_count=0,
            delta_from_avg=None,
            trend="none",
        )

    count = len(window_vals)
    avg = sum(window_vals) / count
    min_val = min(window_vals)
    max_val = max(window_vals)
    delta = latest.value - avg

    trend = "steady"
    if count >= 4:
        mid = count // 2
        first_half = sum(window_vals[:mid]) / mid
        second_half = sum(window_vals[mid:]) / (count - mid)
        diff = second_half - first_half
        scale = max(abs(avg) * 0.015, trend_epsilon)
        if diff > scale:
            trend = "rising"
        elif diff < -scale:
            trend = "falling"

    return RollingSummary(
        latest_value=latest.value,
        latest_timestamp=latest.timestamp,
        rolling_avg=avg,
        rolling_min=min_val,
        rolling_max=max_val,
        sample_count=count,
        delta_from_avg=delta,
        trend=trend,
    )


def annotate_rolling_series(
    samples: Sequence[SamplePoint],
    window_seconds: float,
) -> list[tuple[SamplePoint, float]]:
    """Compute each sample's trailing rolling average in O(n) using two pointers."""
    if not samples:
        return []

    ordered = sorted(samples, key=lambda s: (s.timestamp, s.id))
    result: list[tuple[SamplePoint, float]] = []
    left = 0
    running_sum = 0.0

    for right, sample in enumerate(ordered):
        running_sum += sample.value
        cutoff = sample.timestamp - window_seconds
        while left < right and ordered[left].timestamp < cutoff:
            running_sum -= ordered[left].value
            left += 1
        count = right - left + 1
        result.append((sample, running_sum / count))

    return result
