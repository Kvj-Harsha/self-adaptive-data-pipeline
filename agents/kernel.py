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
import os
import time
from concurrent.futures import Future, ThreadPoolExecutor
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
from agents.reasoner import BudgetExceeded, OllamaClient, Reasoner
from agents.verifier import Verifier

logger = logging.getLogger("kernel")

CAPACITY_KEY = "bda:reasoner:capacity_per_worker"  # survives kernel restarts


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
        # LLM calls take seconds; run them off the tick thread so the Fast
        # Controller keeps reacting every poll_interval_s. One call at a time.
        self._llm_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="llm")
        self._pending: Optional[tuple[str, Future]] = None
        saved_capacity = self._r.get(CAPACITY_KEY)
        if saved_capacity and reasoner is not None and hasattr(reasoner, "_capacity"):
            reasoner._capacity = float(saved_capacity)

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
            "llm_local": isinstance(getattr(self._reasoner, "_llm", None), OllamaClient),
        }), ex=30)
        if mode != self._last_mode:
            logger.info("mode -> %s", mode)
            self._last_mode = mode

        snapshot = self._metrics.poll()
        if snapshot is None:
            return
        if hasattr(self._reasoner, "observe"):
            self._reasoner.observe(snapshot, self._config)
            if self._reasoner.capacity_per_worker:
                self._r.set(CAPACITY_KEY, self._reasoner.capacity_per_worker)
        self._collect_llm_result(snapshot, mode)
        if mode == "off":
            return

        action = fast_controller_decide(snapshot, self._config)
        if action is not None:
            self._dispatch(snapshot, action, "fast_controller")
            return

        if mode != "full" or self._pending is not None:
            return
        now = time.time()
        if self._reasoner and now - self._last_reasoner_call >= self._cfg.reasoner_interval_s:
            self._last_reasoner_call = now
            self._pending = ("reasoner", self._llm_pool.submit(self._reasoner.decide, snapshot, self._config))
        elif meta_on and self._meta and now - self._last_meta_call >= self._cfg.meta_interval_s:
            self._last_meta_call = now
            self._pending = ("meta_learner", self._llm_pool.submit(self._meta.reflect, self._config))

    def _collect_llm_result(self, snapshot: MetricSnapshot, mode: str) -> None:
        """Handle a finished background LLM call. Its proposal is verified
        against the latest snapshot, not the one it was asked about."""
        if self._pending is None or not self._pending[1].done():
            return
        layer, future = self._pending
        self._pending = None
        llm = self._llm_stats(layer)
        try:
            result = future.result()
        except BudgetExceeded as exc:
            events.publish(self._r, layer, "error", detail=str(exc))
            return
        except Exception as exc:
            logger.error("%s call failed: %s", layer, exc)
            events.publish(self._r, layer, "error", detail=f"LLM call failed: {exc}", llm=llm)
            return
        if mode != "full":
            logger.info("discarding %s result: mode changed to %s", layer, mode)
            return
        if layer == "meta_learner":
            new_config, changes, reason = result
            self._config = new_config
            events.publish(self._r, layer, "config" if changes else "hold", changes=changes, reason=reason, llm=llm)
            return
        if result is None:
            events.publish(self._r, layer, "error", detail="unparseable LLM reply", llm=llm)
        elif is_noop(result, snapshot):
            events.publish(self._r, layer, "hold", action=result.action, value=result.value,
                           reason=result.reason, llm=llm, metrics=_brief(snapshot))
        else:
            self._dispatch(snapshot, result, layer, llm=llm)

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

    def _llm_stats(self, layer: str = "reasoner") -> Optional[dict]:
        agent = self._meta if layer == "meta_learner" else self._reasoner
        call = getattr(getattr(agent, "_llm", None), "last_call", None)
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

    client = OllamaClient(budget=budget) if backend == "ollama" else OpenRouterClient(budget=budget)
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
    from agents.dotenv import load_dotenv

    load_dotenv()
    parser.add_argument("--llm-backend", choices=["openrouter", "ollama"],
                        default=os.environ.get("LLM_BACKEND", "openrouter"))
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
