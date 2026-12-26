"""Unit tests for threshold evaluation and alert hysteresis."""

from app.alerts import (
    ThresholdRule,
    evaluate_threshold,
    format_alert_message,
    should_resolve_alert,
)


def _temp_rule(**overrides) -> ThresholdRule:
    base = dict(
        metric="temperature",
        warn_low=15.0,
        crit_low=10.0,
        warn_high=26.5,
        crit_high=30.0,
        hysteresis=0.5,
        eval_mode="rolling_avg",
        window_seconds=60,
        enabled=True,
    )
    base.update(overrides)
    return ThresholdRule(**base)


def test_evaluate_normal_warning_critical():
    rule = _temp_rule()
    assert evaluate_threshold(22.0, rule).severity == "normal"

    warn_high = evaluate_threshold(27.0, rule)
    assert warn_high.severity == "warning"
    assert warn_high.direction == "high"
    assert warn_high.threshold_value == 26.5

    crit_high = evaluate_threshold(30.5, rule)
    assert crit_high.severity == "critical"
    assert crit_high.direction == "high"
    assert crit_high.threshold_value == 30.0

    warn_low = evaluate_threshold(14.0, rule)
    assert warn_low.severity == "warning"
    assert warn_low.direction == "low"
    assert warn_low.threshold_value == 15.0

    crit_low = evaluate_threshold(9.0, rule)
    assert crit_low.severity == "critical"
    assert crit_low.direction == "low"
    assert crit_low.threshold_value == 10.0


def test_disabled_rule_always_normal_and_resolves():
    rule = _temp_rule(enabled=False)
    assert evaluate_threshold(45.0, rule).severity == "normal"
    assert should_resolve_alert(45.0, rule, "high") is True


def test_hysteresis_prevents_flapping():
    rule = _temp_rule(warn_high=26.5, warn_low=15.0, hysteresis=0.5)
    # Just under warn_high stays active inside hysteresis margin [26.0, 26.5).
    assert should_resolve_alert(26.2, rule, "high") is False
    assert should_resolve_alert(26.0, rule, "high") is False
    assert should_resolve_alert(25.9, rule, "high") is True

    # Low direction requires rising strictly above warn_low + hysteresis (15.5).
    assert should_resolve_alert(15.3, rule, "low") is False
    assert should_resolve_alert(15.5, rule, "low") is False
    assert should_resolve_alert(15.6, rule, "low") is True


def test_format_alert_message_is_readable():
    msg = format_alert_message(
        station_name="North Lab",
        metric="co2",
        severity="warning",
        direction="high",
        eval_mode="rolling_avg",
        window_seconds=60,
        value=1080.0,
        threshold_value=950.0,
    )
    assert "North Lab" in msg
    assert "CO₂ 1m avg" in msg
    assert "1,080 ppm" in msg
    assert "950 ppm" in msg
