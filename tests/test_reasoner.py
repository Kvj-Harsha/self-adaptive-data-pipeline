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


def test_budget_blocks_calls_after_limit(fake_redis):
    budget = Budget(fake_redis, limit_usd=0.01)
    budget.check()
    budget.record(LLMCall(model="m", prompt_tokens=100, completion_tokens=20, cost_usd=0.02))
    assert budget.spent() == pytest.approx(0.02)
    with pytest.raises(BudgetExceeded):
        budget.check()
