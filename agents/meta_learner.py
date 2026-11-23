"""
Meta-Learner (Person C, PLAN.md Day 9).

Periodically reflects on recent ExperienceTuples in the Knowledge Base and
proposes updated AdaptationConfig thresholds, written to the shared config
store. Person A's Kernel hot-reloads this on every poll (Day 10-11) --
don't require a restart.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

from agents.contracts import AdaptationConfig
from agents.knowledge_base import KnowledgeBase
from agents.reasoner import LLMClient, extract_json_object

logger = logging.getLogger("meta_learner")

CONFIG_PATH = Path("data/adaptation_config.json")

REFLECT_PROMPT = """You are the Meta-Learner for a self-adaptive data
pipeline. Given the recent experience tuples below (context, decision,
outcome), identify any recurring pattern that suggests the current
thresholds are mistimed (e.g. reacting too late or too often). Respond
with ONLY a single JSON object, no markdown fences and no other text,
with these exact fields (keep any you don't want to change the same as
in current_config): {"lag_critical": <int>, "batch_time_critical_ms":
<float>, "max_executors": <int>, "min_executors": <int>, "cooldown_s":
<int>}. If nothing stands out, return current_config's values unchanged."""


class MetaLearner:
    def __init__(self, llm: LLMClient, kb: KnowledgeBase, config_path: Path = CONFIG_PATH):
        self._llm = llm
        self._kb = kb
        self._config_path = config_path

    def reflect(self, current_config: AdaptationConfig) -> AdaptationConfig:
        """TODO (Person C, Day 9): this is a single-shot reflection call.
        Run it on a timer (e.g. every 5 min) from a small loop script,
        not on every Kernel cycle. Falls back to returning the config
        unchanged (still re-written, so updated_at advances) if the LLM
        response can't be parsed -- a bad response should never crash
        the reflection loop."""
        history = self._kb.recent(100)
        payload = {
            "current_config": current_config.to_dict(),
            "recent_history": [h.to_dict() for h in history],
        }
        raw = self._llm.complete(REFLECT_PROMPT, json.dumps(payload))
        data = extract_json_object(raw)
        if data is None:
            logger.warning("could not parse Meta-Learner response as JSON: %r", raw)
            new_config = current_config
        else:
            new_config = AdaptationConfig.from_dict(data)
        self._write_config(new_config)
        return new_config

    def _write_config(self, config: AdaptationConfig) -> None:
        self._config_path.parent.mkdir(parents=True, exist_ok=True)
        self._config_path.write_text(json.dumps(config.to_dict()))


def load_config(path: Path = CONFIG_PATH) -> AdaptationConfig:
    """Used by the Kernel to hot-reload config on every poll."""
    if not path.exists():
        return AdaptationConfig()
    return AdaptationConfig.from_dict(json.loads(path.read_text()))


if __name__ == "__main__":
    import argparse
    import time

    from agents.reasoner import OllamaClient, OpenRouterClient

    parser = argparse.ArgumentParser()
    parser.add_argument("--llm-backend", choices=["openrouter", "ollama"], default="openrouter")
    parser.add_argument("--model", default=None)
    parser.add_argument("--interval-s", type=float, default=60.0)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    if args.llm_backend == "openrouter":
        llm = OpenRouterClient(model=args.model or "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free")
    else:
        llm = OllamaClient(model=args.model or "qwen2.5:7b")

    meta = MetaLearner(llm=llm, kb=KnowledgeBase())
    while True:
        try:
            config = meta.reflect(load_config())
            logger.info("reflected -> %s", config)
        except Exception:
            logger.exception("meta-learner reflection failed")
        time.sleep(args.interval_s)
