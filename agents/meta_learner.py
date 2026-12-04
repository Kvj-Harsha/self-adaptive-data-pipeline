"""
Meta-Learner: periodically reflects on recent decisions in the Knowledge
Base and retunes the AdaptationConfig thresholds. The Kernel hot-reloads
the config on every tick, so changes apply without a restart.
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

from agents.contracts import AdaptationConfig
from agents.knowledge_base import KnowledgeBase
from agents.reasoner import LLMClient, extract_json_object

logger = logging.getLogger("meta_learner")

CONFIG_PATH = Path("data/adaptation_config.json")

# The LLM may tune within these bounds and no further: the Verifier enforces
# whatever the config says, so the config itself needs a hard backstop.
BOUNDS = {
    "lag_critical": (2_000, 20_000),
    "batch_time_critical_ms": (3_000.0, 30_000.0),
    "max_executors": (1, 3),
    "min_executors": (1, 1),
    "cooldown_s": (10, 120),
}

REFLECT_PROMPT = """You are the Meta-Learner of a self-adaptive streaming pipeline.
Below are the current thresholds and the recent decisions (with the metrics
each was made under). Look for patterns that suggest a threshold is
mistimed, for example:
- lag_critical: throttles that fire repeatedly and get reverted quickly
  (too low), or lag growing far past it before anyone reacts (too high).
- cooldown_s: scale actions flapping up and down (too short), or scaling
  that was needed but blocked for long (too long).
Change at most two values, by modest amounts, and only with evidence.
Respond with ONLY one JSON object, no markdown:
{"lag_critical": <int>, "batch_time_critical_ms": <number>, "max_executors": <int>,
 "min_executors": <int>, "cooldown_s": <int>, "reason": "<what pattern you saw>"}"""


def _clamp(name: str, value):
    lo, hi = BOUNDS[name]
    return type(lo)(min(max(value, lo), hi))


class MetaLearner:
    def __init__(self, llm: LLMClient, kb: KnowledgeBase, config_path: Path = CONFIG_PATH):
        self._llm = llm
        self._kb = kb
        self._config_path = config_path

    def reflect(self, current: AdaptationConfig) -> tuple[AdaptationConfig, dict, str]:
        """Returns (new_config, {field: [old, new]}, reason). Leaves the
        config unchanged if the reply can't be parsed."""
        history = self._kb.recent(40)
        payload = {
            "current_config": {k: v for k, v in current.to_dict().items() if k != "updated_at"},
            "recent_decisions": [
                {
                    "action": h.decision.action, "value": h.decision.value, "by": h.decision.proposed_by,
                    "lag": h.context.kafka_lag, "workers": h.context.spark_executor_count,
                    "throttle": h.context.producer_throttle, "t": round(h.ts),
                }
                for h in history
            ],
        }
        data = extract_json_object(self._llm.complete(REFLECT_PROMPT, json.dumps(payload)))
        if data is None:
            logger.warning("could not parse Meta-Learner reply")
            return current, {}, "unparseable reply; config unchanged"

        updated = current.to_dict()
        changes = {}
        for name in BOUNDS:
            if name in data:
                try:
                    new = _clamp(name, float(data[name]))
                except (TypeError, ValueError):
                    continue
                if new != updated[name]:
                    changes[name] = [updated[name], new]
                    updated[name] = new
        new_config = AdaptationConfig.from_dict({**updated, "updated_at": time.time()})
        self.write_config(new_config)
        return new_config, changes, str(data.get("reason", ""))

    def write_config(self, config: AdaptationConfig) -> None:
        self._config_path.parent.mkdir(parents=True, exist_ok=True)
        self._config_path.write_text(json.dumps(config.to_dict()))


def load_config(path: Path = CONFIG_PATH) -> AdaptationConfig:
    """Used by the Kernel to hot-reload config on every tick."""
    if not path.exists():
        return AdaptationConfig()
    return AdaptationConfig.from_dict(json.loads(path.read_text()))
