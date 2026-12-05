from agents.contracts import AdaptationConfig
from agents.fast_controller import decide

CFG = AdaptationConfig(lag_critical=5000, batch_time_critical_ms=9000, max_executors=3)


def test_restores_minimum_workers_after_crash(snap):
    action = decide(snap(spark_executor_count=0, kafka_lag=100), CFG)
    assert action.action == "scale_spark_executors" and action.value == 1


def test_quiet_when_healthy(snap):
    assert decide(snap(), CFG) is None


def test_throttles_when_lag_critical(snap):
    action = decide(snap(kafka_lag=8000), CFG)
    assert action.action == "throttle_producer" and action.value == 0.5
    assert action.proposed_by == "fast_controller"


def test_does_not_rethrottle_when_already_throttled(snap):
    assert decide(snap(kafka_lag=8000, producer_throttle=0.5), CFG) is None


def test_scales_up_when_batches_overrun(snap):
    action = decide(snap(spark_batch_time_ms=12000, spark_executor_count=1), CFG)
    assert action.action == "scale_spark_executors" and action.value == 2


def test_never_scales_past_max(snap):
    assert decide(snap(spark_batch_time_ms=12000, spark_executor_count=3), CFG) is None


def test_restores_throttle_once_lag_clears(snap):
    action = decide(snap(kafka_lag=200, producer_throttle=0.5), CFG)
    assert action.action == "throttle_producer" and action.value == 1.0


def test_keeps_throttle_while_lag_still_elevated(snap):
    assert decide(snap(kafka_lag=3000, producer_throttle=0.5), CFG) is None
