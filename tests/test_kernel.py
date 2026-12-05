import json
import threading
import time

import pytest

from agents import events, kernel as kernel_mod
from agents.contracts import ActionObject, AdaptationConfig
from agents.kernel import Kernel, KernelConfig, is_noop


class FakeMetrics:
    def __init__(self, snapshot):
        self.snapshot = snapshot

    def poll(self):
        return self.snapshot


class FakeExecution:
    def __init__(self):
        self.executed = []

    def execute(self, action, on_done=None):
        self.executed.append(action)
        if on_done:
            on_done(True, "ok")


class FakeKB:
    def __init__(self):
        self.records = []

    def record(self, experience):
        self.records.append(experience)

    def recent(self, n):
        return self.records[-n:]


class FakeReasoner:
    def __init__(self, action):
        self.action, self.calls, self.last_call = action, 0, None

    def decide(self, snapshot, config):
        self.calls += 1
        return self.action


@pytest.fixture(autouse=True)
def default_config(monkeypatch):
    monkeypatch.setattr(kernel_mod, "load_config", lambda: AdaptationConfig(lag_critical=5000, cooldown_s=20))


def make_kernel(fake_redis, snapshot, reasoner=None, mode="full"):
    fake_redis.set(events.MODE_KEY, mode)
    execution = FakeExecution()
    k = Kernel(FakeMetrics(snapshot), execution, FakeKB(), fake_redis, reasoner=reasoner,
               kernel_config=KernelConfig(reasoner_interval_s=0))
    return k, execution


def published(fake_redis):
    return [json.loads(f["data"]) for f in fake_redis.stream]


def tick_until_llm_done(k):
    """LLM calls run in the background; their result is handled on a later tick."""
    k.tick()
    if k._pending is not None:
        k._pending[1].result(timeout=5)
    k.tick()


def test_off_mode_observes_only(fake_redis, snap):
    k, execution = make_kernel(fake_redis, snap(kafka_lag=50_000), mode="off")
    k.tick()
    assert execution.executed == []


def test_fast_controller_acts_in_reactive_mode(fake_redis, snap):
    reasoner = FakeReasoner(None)
    k, execution = make_kernel(fake_redis, snap(kafka_lag=9000), reasoner=reasoner, mode="reactive")
    k.tick()
    assert [a.action for a in execution.executed] == ["throttle_producer"]
    assert reasoner.calls == 0
    kinds = [e["kind"] for e in published(fake_redis)]
    assert "action" in kinds and "executed" in kinds


def test_reasoner_action_is_verified_and_executed(fake_redis, snap):
    reasoner = FakeReasoner(ActionObject("scale_spark_executors", 3, "need capacity", "reasoner"))
    k, execution = make_kernel(fake_redis, snap(), reasoner=reasoner)
    tick_until_llm_done(k)
    assert execution.executed[0].value == 3
    assert published(fake_redis)[0]["verdict"] == "accepted"


def test_reasoner_unsafe_action_is_rejected_not_executed(fake_redis, snap):
    reasoner = FakeReasoner(ActionObject("scale_spark_executors", 10, "go big", "reasoner"))
    k, execution = make_kernel(fake_redis, snap(), reasoner=reasoner)
    tick_until_llm_done(k)
    assert execution.executed == []
    event = published(fake_redis)[0]
    assert event["kind"] == "rejected" and "outside" in event["verdict_reason"]


def test_reasoner_noop_is_a_hold(fake_redis, snap):
    reasoner = FakeReasoner(ActionObject("scale_spark_executors", 1, "fine as is", "reasoner"))
    k, execution = make_kernel(fake_redis, snap(spark_executor_count=1), reasoner=reasoner)
    tick_until_llm_done(k)
    assert execution.executed == []
    assert published(fake_redis)[0]["kind"] == "hold"


class SlowReasoner(FakeReasoner):
    def __init__(self, action, release):
        super().__init__(action)
        self.release = release

    def decide(self, snapshot, config):
        self.release.wait(timeout=5)
        return super().decide(snapshot, config)


def test_slow_llm_does_not_block_the_fast_controller(fake_redis, snap):
    release = threading.Event()
    reasoner = SlowReasoner(ActionObject("scale_spark_executors", 3, "need capacity", "reasoner"), release)
    metrics_snapshot = snap()
    k, execution = make_kernel(fake_redis, metrics_snapshot, reasoner=reasoner)
    k.tick()  # Reasoner call starts in the background and blocks there
    k._metrics.snapshot = snap(kafka_lag=9000)
    started = time.time()
    k.tick()  # crisis while the LLM is still thinking
    assert time.time() - started < 1.0
    assert [a.action for a in execution.executed] == ["throttle_producer"]
    release.set()
    k._pending[1].result(timeout=5)
    k._metrics.snapshot = snap(kafka_lag=9000, producer_throttle=0.5)
    k.tick()
    assert [a.action for a in execution.executed] == ["throttle_producer", "scale_spark_executors"]


def test_llm_result_discarded_if_mode_changed(fake_redis, snap):
    reasoner = FakeReasoner(ActionObject("scale_spark_executors", 3, "need capacity", "reasoner"))
    k, execution = make_kernel(fake_redis, snap(), reasoner=reasoner)
    k.tick()
    k._pending[1].result(timeout=5)
    fake_redis.set(events.MODE_KEY, "off")
    k.tick()
    assert execution.executed == []


def test_is_noop(snap):
    s = snap(spark_executor_count=2, producer_throttle=1.0)
    assert is_noop(ActionObject("scale_spark_executors", 2, "", "reasoner"), s)
    assert is_noop(ActionObject("throttle_producer", 1.0, "", "reasoner"), s)
    assert not is_noop(ActionObject("scale_spark_executors", 3, "", "reasoner"), s)
