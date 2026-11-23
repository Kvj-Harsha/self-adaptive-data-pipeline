"""
Kernel (Person B, PLAN.md Day 1-2 stub, wired up through Day 11).

Central orchestrator. Polls the Metric Collector; on crisis, dispatches
to the Fast Controller; otherwise, dispatches to the Reasoner. Every
decision is verified before execution and logged to the Knowledge Base.

Run standalone for local testing:
    python -m agents.kernel
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Optional

from agents.contracts import ActionObject, AdaptationConfig, ExperienceTuple, MetricSnapshot
from agents.execution_adapter import ExecutionAdapter
from agents.fast_controller import decide as fast_controller_decide
from agents.knowledge_base import KnowledgeBase
from agents.meta_learner import load_config
from agents.metric_collector import MetricCollector
from agents.verifier import Verifier

logger = logging.getLogger("kernel")


@dataclass
class KernelConfig:
    poll_interval_s: float = 5.0       # Fast Controller eligibility check
    reasoner_interval_s: float = 30.0  # how often to consult the Reasoner


class Kernel:
    def __init__(
        self,
        metric_collector: MetricCollector,
        execution_adapter: ExecutionAdapter,
        knowledge_base: KnowledgeBase,
        verifier: Optional[Verifier] = None,
        reasoner=None,  # agents.reasoner.Reasoner, wired in Day 10-11 (kept
                         # untyped here to avoid a hard dependency on an LLM
                         # client during Layer-1-only testing)
        kernel_config: KernelConfig = KernelConfig(),
    ):
        self._metrics = metric_collector
        self._execution = execution_adapter
        self._kb = knowledge_base
        self._config = load_config()
        self._verifier = verifier or Verifier()
        self._reasoner = reasoner
        self._kernel_config = kernel_config
        self._last_reasoner_call = 0.0

    def tick(self) -> None:
        """One polling cycle. Call this in a loop (see run_forever)."""
        self._config = load_config()  # hot-reload, no restart needed
        snapshot = self._metrics.poll()
        if snapshot is None:
            logger.debug("no snapshot available yet")
            return

        action = fast_controller_decide(snapshot, self._config)
        if action is not None:
            self._dispatch(snapshot, action)
            return

        now = time.time()
        if self._reasoner is not None and now - self._last_reasoner_call >= (
            self._kernel_config.reasoner_interval_s
        ):
            self._last_reasoner_call = now
            action = self._reasoner.decide(snapshot, self._config)
            if action is not None:
                self._dispatch(snapshot, action)

    def _dispatch(self, snapshot: MetricSnapshot, action: ActionObject) -> None:
        result = self._verifier.verify(action, self._config)
        if not result.accepted:
            logger.warning("verifier rejected action=%s reason=%s", action, result.reason)
            return
        self._execution.execute(action)
        self._kb.record(ExperienceTuple(ts=time.time(), context=snapshot, decision=action))

    def run_forever(self) -> None:
        while True:
            try:
                self.tick()
            except Exception:
                logger.exception("kernel tick failed")
            time.sleep(self._kernel_config.poll_interval_s)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--with-reasoner",
        action="store_true",
        help="Wire in the LLM Reasoner (configuration #3/#4 from PLAN.md). "
        "Without this flag, runs Fast-Controller-only (configuration #2).",
    )
    parser.add_argument(
        "--llm-backend", choices=["openrouter", "ollama"], default="openrouter"
    )
    parser.add_argument("--model", default=None, help="Defaults per --llm-backend if omitted.")
    parser.add_argument("--reasoner-interval-s", type=float, default=30.0)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    reasoner = None
    if args.with_reasoner:
        from agents.reasoner import OllamaClient, OpenRouterClient, Reasoner

        if args.llm_backend == "openrouter":
            llm = OpenRouterClient(
                model=args.model or "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free"
            )
        else:
            llm = OllamaClient(model=args.model or "qwen2.5:7b")
        reasoner = Reasoner(llm=llm, kb=KnowledgeBase())

    kernel = Kernel(
        metric_collector=MetricCollector(),
        execution_adapter=ExecutionAdapter(),
        knowledge_base=KnowledgeBase(),
        reasoner=reasoner,
        kernel_config=KernelConfig(reasoner_interval_s=args.reasoner_interval_s),
    )
    kernel.run_forever()
