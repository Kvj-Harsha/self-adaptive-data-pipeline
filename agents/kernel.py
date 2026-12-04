"""
Kernel: the orchestrator. Every tick it reads the latest metrics, lets the
Fast Controller react to crises, consults the Reasoner on an interval, runs
the Meta-Learner on a longer interval, and sends every proposal through the
Verifier before execution. Each step is published to the event stream.

The agent mode is read from Redis every tick, so the Control Room can
switch between off / reactive / full live:
    off       observe only
    reactive  Fast Controller only
    full      Fast Controller + LLM Reasoner (+ Meta-Learner if enabled)

    python -m agents.kernel
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from typing import Optional

import redis

from agents import events
from agents.contracts import ActionObject, AdaptationConfig, ExperienceTuple, MetricSnapshot
from agents.execution_adapter import ExecutionAdapter
from agents.fast_controller import decide as fast_controller_decide
from agents.knowledge_base import KnowledgeBase
from agents.meta_learner import MetaLearner, load_config
from agents.metric_collector import MetricCollector
from agents.reasoner import BudgetExceeded, Reasoner
from agents.verifier import Verifier

logger = logging.getLogger("kernel")


@dataclass
class KernelConfig:
    poll_interval_s: float = 2.0
    reasoner_interval_s: float = 12.0
    meta_interval_s: float = 90.0
    default_mode: str = "full"


def is_noop(action: ActionObject, snapshot: MetricSnapshot) -> bool:
    if action.action == "scale_spark_executors":
        return int(action.value) == snapshot.spark_executor_count
    if action.action == "throttle_producer":
        return abs(action.value - snapshot.producer_throttle) < 0.01
    return False


class Kernel:
    def __init__(
        self,
        metric_collector: MetricCollector,
        execution_adapter: ExecutionAdapter,
        knowledge_base: KnowledgeBase,
        redis_client: redis.Redis,
        reasoner: Optional[Reasoner] = None,
        meta_learner: Optional[MetaLearner] = None,
        verifier: Optional[Verifier] = None,
        kernel_config: KernelConfig = KernelConfig(),
    ):
        self._metrics = metric_collector
        self._execution = execution_adapter
        self._kb = knowledge_base
        self._r = redis_client
        self._reasoner = reasoner
        self._meta = meta_learner
        self._verifier = verifier or Verifier()
        self._cfg = kernel_config
        self._config: AdaptationConfig = load_config()
        self._last_reasoner_call = 0.0
        self._last_meta_call = time.time()
        self._last_mode: Optional[str] = None
        self._last_rejection: dict = {}

    def mode(self) -> str:
        mode = self._r.get(events.MODE_KEY)
        if mode not in events.MODES:
            mode = self._cfg.default_mode
            self._r.set(events.MODE_KEY, mode)
        return mode

    def tick(self) -> None:
        self._config = load_config()  # hot-reload: the Meta-Learner may have changed it
        mode = self.mode()
        meta_on = self._r.get(events.META_KEY) == "1"
        self._r.set(events.HEARTBEAT_KEY, json.dumps({
            "ts": time.time(), "mode": mode, "meta": meta_on, "config": self._config.to_dict(),
            "llm_model": getattr(getattr(self._reasoner, "_llm", None), "model", None),
        }), ex=30)
        if mode != self._last_mode:
            logger.info("mode -> %s", mode)
            self._last_mode = mode

        snapshot = self._metrics.poll()
        if snapshot is None or mode == "off":
            return

        action = fast_controller_decide(snapshot, self._config)
        if action is not None:
            self._dispatch(snapshot, action, "fast_controller")
            return

        now = time.time()
        if mode == "full" and self._reasoner and now - self._last_reasoner_call >= self._cfg.reasoner_interval_s:
            self._last_reasoner_call = now
            self._consult_reasoner(snapshot)

        if mode == "full" and meta_on and self._meta and now - self._last_meta_call >= self._cfg.meta_interval_s:
            self._last_meta_call = now
            self._reflect()

    def _consult_reasoner(self, snapshot: MetricSnapshot) -> None:
        try:
            action = self._reasoner.decide(snapshot, self._config)
        except BudgetExceeded as exc:
            events.publish(self._r, "reasoner", "error", detail=str(exc))
            return
        except Exception as exc:
            logger.exception("reasoner call failed")
            events.publish(self._r, "reasoner", "error", detail=f"LLM call failed: {exc}", llm=self._llm_stats())
            return
        if action is None:
            events.publish(self._r, "reasoner", "error", detail="unparseable LLM reply", llm=self._llm_stats())
            return
        if is_noop(action, snapshot):
            events.publish(self._r, "reasoner", "hold", action=action.action, value=action.value,
                           reason=action.reason, llm=self._llm_stats(), metrics=_brief(snapshot))
            return
        self._dispatch(snapshot, action, "reasoner", llm=self._llm_stats())

    def _reflect(self) -> None:
        try:
            new_config, changes, reason = self._meta.reflect(self._config)
        except Exception as exc:
            logger.exception("meta-learner reflection failed")
            events.publish(self._r, "meta_learner", "error", detail=str(exc))
            return
        self._config = new_config
        llm = self._meta._llm.last_call.to_dict() if self._meta._llm.last_call else None
        events.publish(self._r, "meta_learner", "config" if changes else "hold",
                       changes=changes, reason=reason, llm=llm)

    def _dispatch(self, snapshot: MetricSnapshot, action: ActionObject, layer: str, llm: Optional[dict] = None) -> None:
        result = self._verifier.verify(action, self._config, snapshot)
        base = dict(action=action.action, value=action.value, reason=action.reason,
                    verdict="accepted" if result.accepted else "rejected",
                    verdict_reason=result.reason, llm=llm, metrics=_brief(snapshot))
        if not result.accepted:
            # A rule that keeps firing during a cooldown would otherwise flood
            # the feed with the same rejection every tick.
            key = (layer, action.action, action.value)
            if time.time() - self._last_rejection.get(key, 0.0) >= self._config.cooldown_s:
                self._last_rejection[key] = time.time()
                logger.warning("verifier rejected %s: %s", action, result.reason)
                events.publish(self._r, layer, "rejected", **base)
            return
        events.publish(self._r, layer, "action", **base)
        self._kb.record(ExperienceTuple(ts=time.time(), context=snapshot, decision=action))

        def on_done(ok: bool, detail: str) -> None:
            events.publish(self._r, "execution", "executed" if ok else "error",
                           action=action.action, value=action.value, detail=detail, ok=ok)

        self._execution.execute(action, on_done)

    def _llm_stats(self) -> Optional[dict]:
        call = self._reasoner.last_call if self._reasoner else None
        return call.to_dict() if call else None

    def run_forever(self) -> None:
        events.publish(self._r, "system", "started", detail=f"kernel up, mode={self.mode()}")
        while True:
            started = time.time()
            try:
                self.tick()
            except Exception:
                logger.exception("kernel tick failed")
            time.sleep(max(0.0, self._cfg.poll_interval_s - (time.time() - started)))


def _brief(s: MetricSnapshot) -> dict:
    return {"lag": s.kafka_lag, "workers": s.spark_executor_count,
            "in_rate": round(s.producer_rate), "processed_rate": round(s.spark_processed_rate),
            "throttle": s.producer_throttle}


def build_llm(backend: str, model: Optional[str], budget):
    from agents.reasoner import OllamaClient, OpenRouterClient

    if backend == "ollama":
        return OllamaClient(model=model or "qwen2.5:7b")
    client = OpenRouterClient(budget=budget)
    if model:
        client.model = model
    return client


if __name__ == "__main__":
    import argparse

    from agents.reasoner import Budget

    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=events.MODES, default=None,
                        help="set the agent mode at startup (otherwise keep whatever Redis has, default full)")
    parser.add_argument("--meta", action="store_true", help="enable the Meta-Learner at startup")
    parser.add_argument("--llm-backend", choices=["openrouter", "ollama"], default="openrouter")
    parser.add_argument("--model", default=None)
    parser.add_argument("--reasoner-interval-s", type=float, default=12.0)
    parser.add_argument("--meta-interval-s", type=float, default=90.0)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    if args.mode:
        r.set(events.MODE_KEY, args.mode)
    if args.meta:
        r.set(events.META_KEY, "1")

    kb = KnowledgeBase()
    reasoner = meta = None
    try:
        llm = build_llm(args.llm_backend, args.model, Budget(r))
        reasoner = Reasoner(llm=llm, kb=kb)
        meta = MetaLearner(llm=llm, kb=kb)
    except RuntimeError as exc:
        logger.error("LLM layer disabled: %s", exc)
        events.publish(r, "system", "error", detail=f"LLM layer disabled: {exc}")

    Kernel(
        metric_collector=MetricCollector(),
        execution_adapter=ExecutionAdapter(),
        knowledge_base=kb,
        redis_client=r,
        reasoner=reasoner,
        meta_learner=meta,
        kernel_config=KernelConfig(reasoner_interval_s=args.reasoner_interval_s,
                                   meta_interval_s=args.meta_interval_s),
    ).run_forever()
