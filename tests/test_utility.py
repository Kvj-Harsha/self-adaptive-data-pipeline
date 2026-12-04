import time

from agents.contracts import SLA_LAG_THRESHOLD, ActionObject, ExperienceTuple
from experiments.utility import avg_cost, oscillation_rate, sla_violation_rate, total_utility


def exp(snap, value):
    return ExperienceTuple(ts=time.time(), context=snap(), decision=ActionObject("scale_spark_executors", value, "", "reasoner"))


def test_sla_violation_rate(snap):
    snaps = [snap(kafka_lag=SLA_LAG_THRESHOLD + 1), snap(kafka_lag=10), snap(kafka_lag=10), snap(kafka_lag=10)]
    assert sla_violation_rate(snaps) == 0.25
    assert sla_violation_rate([]) == 0.0


def test_avg_cost_scales_with_executors(snap):
    assert avg_cost([snap(spark_executor_count=3)], max_executors=3) == 1.0
    assert avg_cost([snap(spark_executor_count=1), snap(spark_executor_count=2)], max_executors=3) == 0.5


def test_oscillation_counts_direction_reversals(snap):
    assert oscillation_rate([exp(snap, v) for v in (1, 2, 3)]) == 0.0
    assert oscillation_rate([exp(snap, v) for v in (1, 2, 1, 2)]) == 1.0


def test_perfect_run_scores_one(snap):
    snaps = [snap(kafka_lag=0, spark_executor_count=0)]
    assert total_utility(snaps, [], max_executors=3) == 1.0
