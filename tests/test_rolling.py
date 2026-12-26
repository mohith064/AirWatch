"""Unit tests for time-window rolling averages and trend detection."""

from app.rolling import SamplePoint, annotate_rolling_series, compute_rolling_summary


def test_empty_samples_returns_none_summary():
    summary = compute_rolling_summary([], window_seconds=60)
    assert summary.latest_value is None
    assert summary.rolling_avg is None
    assert summary.sample_count == 0
    assert summary.trend == "none"


def test_window_excludes_expired_samples():
    samples = [
        SamplePoint(id=1, timestamp=100.0, value=10.0),
        SamplePoint(id=2, timestamp=140.0, value=20.0),
        SamplePoint(id=3, timestamp=170.0, value=30.0),
        SamplePoint(id=4, timestamp=200.0, value=40.0),
    ]
    summary = compute_rolling_summary(samples, window_seconds=60, now_ts=200.0)
    assert summary.sample_count == 3
    assert summary.rolling_avg == 30.0
    assert summary.rolling_min == 20.0
    assert summary.rolling_max == 40.0
    assert summary.latest_value == 40.0
    assert summary.delta_from_avg == 10.0


def test_out_of_order_samples_handled_cleanly():
    samples = [
        SamplePoint(id=3, timestamp=120.0, value=30.0),
        SamplePoint(id=1, timestamp=100.0, value=10.0),
        SamplePoint(id=2, timestamp=110.0, value=20.0),
    ]
    summary = compute_rolling_summary(samples, window_seconds=60)
    assert summary.latest_value == 30.0
    assert summary.latest_timestamp == 120.0
    assert summary.rolling_avg == 20.0


def test_annotate_rolling_series_matches_brute_force():
    samples = [
        SamplePoint(id=1, timestamp=0.0, value=10.0),
        SamplePoint(id=2, timestamp=15.0, value=20.0),
        SamplePoint(id=3, timestamp=30.0, value=30.0),
        SamplePoint(id=4, timestamp=70.0, value=50.0),
        SamplePoint(id=5, timestamp=80.0, value=40.0),
    ]
    annotated = annotate_rolling_series(samples, window_seconds=30)
    expected = [
        10.0,            # [0]
        15.0,            # [0, 15]
        20.0,            # [0, 15, 30]
        50.0,            # [70] (30 expired)
        45.0,            # [70, 80]
    ]
    assert len(annotated) == len(expected)
    for (pt, avg), exp in zip(annotated, expected):
        assert abs(avg - exp) < 1e-9, f"Mismatch at ts={pt.timestamp}: {avg} != {exp}"


def test_trend_detection_rising_and_falling():
    rising = [
        SamplePoint(id=i, timestamp=float(i * 5), value=20.0 + i * 2.0)
        for i in range(6)
    ]
    falling = [
        SamplePoint(id=i, timestamp=float(i * 5), value=40.0 - i * 2.0)
        for i in range(6)
    ]
    steady = [
        SamplePoint(id=i, timestamp=float(i * 5), value=22.0)
        for i in range(6)
    ]
    assert compute_rolling_summary(rising, window_seconds=60).trend == "rising"
    assert compute_rolling_summary(falling, window_seconds=60).trend == "falling"
    assert compute_rolling_summary(steady, window_seconds=60).trend == "steady"


def test_now_ts_after_all_samples_returns_zero_window_count():
    samples = [SamplePoint(id=1, timestamp=10.0, value=25.0)]
    summary = compute_rolling_summary(samples, window_seconds=30, now_ts=100.0)
    assert summary.latest_value == 25.0
    assert summary.sample_count == 0
    assert summary.rolling_avg is None
