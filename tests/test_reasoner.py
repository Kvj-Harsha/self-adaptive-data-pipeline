import json

import pytest

from agents.contracts import AdaptationConfig
from agents.reasoner import Budget, BudgetExceeded, LLMCall, Reasoner, extract_json_object


@pytest.mark.parametrize("raw", [
    '{"action": "throttle_producer", "value": 1.0}',
    '```json\n{"action": "throttle_producer", "value": 1.0}\n```',
    'Sure! Here is my decision: {"action": "throttle_producer", "value": 1.0} Hope that helps.',
])
def test_extract_json_object_tolerates_wrapping(raw):
    assert extract_json_object(raw) == {"action": "throttle_producer", "value": 1.0}


@pytest.mark.parametrize("raw", ["", "no json here", "[1, 2, 3]", "{broken"])
def test_extract_json_object_returns_none_on_garbage(raw):
    assert extract_json_object(raw) is None


class FakeLLM:
    model = "fake"

    def __init__(self, reply):
        self.reply, self.last_call, self.prompts = reply, None, []

    def complete(self, system, user):
        self.prompts.append(json.loads(user))
        self.last_call = LLMCall(model="fake", latency_ms=5)
        return self.reply


class EmptyKB:
    def recent(self, n):
        return []


def test_decide_parses_action_and_forces_proposer(snap):
    llm = FakeLLM('{"action": "scale_spark_executors", "value": 3, "reason": "lag high", "proposed_by": "operator"}')
    action = Reasoner(llm, EmptyKB()).decide(snap(kafka_lag=9000), AdaptationConfig())
    assert action.action == "scale_spark_executors" and action.value == 3
    assert action.proposed_by == "reasoner"
    assert llm.prompts[0]["current_metrics"]["kafka_lag"] == 9000


def test_decide_returns_none_on_bad_reply(snap):
    assert Reasoner(FakeLLM("I think you should scale"), EmptyKB()).decide(snap(), AdaptationConfig()) is None
    assert Reasoner(FakeLLM('{"value": 2}'), EmptyKB()).decide(snap(), AdaptationConfig()) is None


def test_hold_becomes_keep_current_worker_count(snap):
    action = Reasoner(FakeLLM('{"action": "hold", "value": null, "reason": "fine"}'), EmptyKB()).decide(
        snap(spark_executor_count=2), AdaptationConfig())
    assert action.action == "scale_spark_executors" and action.value == 2


def test_null_value_is_treated_as_hold(snap):
    action = Reasoner(FakeLLM('{"action": "scale_spark_executors", "value": null, "reason": "wait"}'), EmptyKB()).decide(
        snap(spark_executor_count=3), AdaptationConfig())
    assert action.action == "scale_spark_executors" and action.value == 3


def test_scale_in_limited_to_one_worker_per_step(snap):
    action = Reasoner(FakeLLM('{"action": "scale_spark_executors", "value": 1, "reason": "calm"}'), EmptyKB()).decide(
        snap(spark_executor_count=3), AdaptationConfig())
    assert action.value == 2 and "one worker per step" in action.reason


def test_capacity_learned_only_under_backlog(snap):
    cfg = AdaptationConfig(lag_critical=5000)
    r = Reasoner(FakeLLM("{}"), EmptyKB())
    r.observe(snap(kafka_lag=200, spark_processed_rate=150.0, spark_executor_count=1), cfg)
    assert r.capacity_per_worker is None
    r.observe(snap(kafka_lag=8000, spark_processed_rate=1200.0, spark_executor_count=2), cfg)
    assert r.capacity_per_worker == 600.0
    facts = r.facts(snap(kafka_lag=8000, producer_rate=450.0, producer_throttle=0.5, spark_executor_count=1), cfg)
    assert facts["lag_status"] == "critical" and facts["true_demand_events_per_s"] == 900
    assert facts["workers_needed_estimate"] == 2


def test_capacity_ignores_warmup_batches_after_restart(snap):
    cfg = AdaptationConfig(lag_critical=5000)
    r = Reasoner(FakeLLM("{}"), EmptyKB())
    r.observe(snap(kafka_lag=7000, spark_processed_rate=8.0, producer_rate=150.0, spark_executor_count=1), cfg)
    assert r.capacity_per_worker is None
    r.observe(snap(kafka_lag=7000, spark_processed_rate=640.0, producer_rate=450.0, spark_executor_count=1), cfg)
    r.observe(snap(kafka_lag=7000, spark_processed_rate=20.0, producer_rate=150.0, spark_executor_count=1), cfg)
    assert r.capacity_per_worker == 640.0


def test_budget_blocks_calls_after_limit(fake_redis):
    budget = Budget(fake_redis, limit_usd=0.01)
    budget.check()
    budget.record(LLMCall(model="m", prompt_tokens=100, completion_tokens=20, cost_usd=0.02))
    assert budget.spent() == pytest.approx(0.02)
    with pytest.raises(BudgetExceeded):
        budget.check()
