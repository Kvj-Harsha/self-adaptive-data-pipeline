from agents.contracts import ActionObject, AdaptationConfig
from agents.verifier import Verifier

CFG = AdaptationConfig(lag_critical=5000, max_executors=3, min_executors=1, cooldown_s=20)


def scale(n):
    return ActionObject("scale_spark_executors", n, "test", "reasoner")


def test_accepts_scale_within_bounds(snap):
    assert Verifier().verify(scale(2), CFG, snap(), now=1000).accepted


def test_rejects_scale_above_max(snap):
    result = Verifier().verify(scale(10), CFG, snap(), now=1000)
    assert not result.accepted and "outside [1, 3]" in result.reason


def test_rejects_scale_to_zero(snap):
    assert not Verifier().verify(scale(0), CFG, snap(), now=1000).accepted


def test_rejects_fractional_executor_count(snap):
    assert not Verifier().verify(scale(2.5), CFG, snap(), now=1000).accepted


def test_cooldown_blocks_second_scale(snap):
    v = Verifier()
    assert v.verify(scale(2), CFG, snap(), now=1000).accepted
    blocked = v.verify(scale(3), CFG, snap(spark_executor_count=2), now=1010)
    assert not blocked.accepted and "cooldown" in blocked.reason
    assert v.verify(scale(3), CFG, snap(spark_executor_count=2), now=1021).accepted


def test_rejected_scale_does_not_start_cooldown(snap):
    v = Verifier()
    assert not v.verify(scale(10), CFG, snap(), now=1000).accepted
    assert v.verify(scale(2), CFG, snap(), now=1001).accepted


def test_refuses_to_remove_capacity_during_overload(snap):
    result = Verifier().verify(scale(1), CFG, snap(kafka_lag=9000, spark_executor_count=2), now=1000)
    assert not result.accepted and "remove capacity" in result.reason


def test_refuses_scale_down_while_backlog_still_draining(snap):
    result = Verifier().verify(scale(2), CFG, snap(kafka_lag=1200, spark_executor_count=3), now=1000)
    assert not result.accepted and "remove capacity" in result.reason


def test_allows_scale_down_when_calm(snap):
    assert Verifier().verify(scale(1), CFG, snap(kafka_lag=300, spark_executor_count=2), now=1000).accepted


def test_throttle_bounds(snap):
    v = Verifier()
    assert v.verify(ActionObject("throttle_producer", 0.5, "", "fast_controller"), CFG).accepted
    assert not v.verify(ActionObject("throttle_producer", 0.0, "", "fast_controller"), CFG).accepted
    assert not v.verify(ActionObject("throttle_producer", 1.5, "", "fast_controller"), CFG).accepted


def test_unknown_actions_are_not_enabled(snap):
    assert not Verifier().verify(ActionObject("adjust_trigger_interval", 5000, "", "reasoner"), CFG).accepted
