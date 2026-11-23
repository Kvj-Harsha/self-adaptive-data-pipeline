"""
Reasoner (Person C, PLAN.md Day 5-6, wired into the real loop Day 7).

LLM tool-calling agent: given current metrics, goals and invariants, it
may call `query_knowledge_base` and `query_world_model` before proposing
an ActionObject. Backend is swappable (Ollama by default; cloud API added
Day 8 for the ablation) behind the LLMClient interface below.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import List, Optional, Protocol

from agents.contracts import ActionObject, AdaptationConfig, MetricSnapshot
from agents.knowledge_base import KnowledgeBase
from agents.world_model import predict as world_model_predict

logger = logging.getLogger("reasoner")

SYSTEM_PROMPT = """You are the Reasoner in a self-adaptive data pipeline.
Your goals are to keep kafka_lag low AND to minimize cost (each extra
Spark executor has a real ongoing cost -- do not keep more executors
running than the current load needs). Given the current metrics,
invariants, and recent history, propose exactly one action:
- If lag is high and executors are below max_executors, scale UP.
- If lag is low (comfortably near zero) and executors are above
  min_executors, scale DOWN by one -- don't pay for idle capacity once
  the pipeline has caught up. This is as important as scaling up.
- Otherwise, if nothing needs to change, propose throttle_producer with
  value 1.0 (full rate, i.e. a no-op) rather than an unnecessary scaling
  action.
Use the provided tools to check history and simulate the effect of an
action before deciding. Respond with ONLY a single JSON object, no
markdown fences and no other text, matching the ActionObject schema:
{"action": "scale_spark_executors" | "throttle_producer" | "adjust_trigger_interval",
 "value": <number>, "reason": <string>, "proposed_by": "reasoner"}"""

_JSON_OBJECT_RE = re.compile(r"\{.*\}", re.DOTALL)


def extract_json_object(raw: str) -> Optional[dict]:
    """LLMs -- especially smaller local models -- often wrap JSON in
    markdown fences or add explanatory prose around it. Strip fences,
    then fall back to grabbing the first {...} block."""
    text = raw.strip()
    if text.startswith("```"):
        text = text.strip("`")
        text = text.split("\n", 1)[-1] if "\n" in text else text
        if text.lower().startswith("json"):
            text = text[4:]
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    match = _JSON_OBJECT_RE.search(raw)
    if match:
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            return None
    return None


class LLMClient(Protocol):
    def complete(self, system: str, user: str) -> str:
        """Return the model's raw text response for a single-turn prompt."""
        ...


@dataclass
class OllamaClient:
    """Default local backend (PLAN.md decision: Ollama by default)."""

    model: str = "llama3.1:8b"
    host: str = "http://localhost:11434"

    def complete(self, system: str, user: str) -> str:
        import requests

        resp = requests.post(
            f"{self.host}/api/chat",
            json={
                "model": self.model,
                "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                ],
                "format": "json",  # ask Ollama to constrain output to valid JSON
                "stream": False,
            },
            timeout=60,
        )
        resp.raise_for_status()
        return resp.json()["message"]["content"]


@dataclass
class OpenRouterClient:
    """Cloud backend via OpenRouter's OpenAI-compatible API (PLAN.md's
    cloud-ablation decision). Reads OPENROUTER_API_KEY from the
    environment (see .env.example) rather than taking it as a literal so
    the key never ends up hardcoded in a file that could get committed."""

    model: str = "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free"
    api_key: Optional[str] = None
    base_url: str = "https://openrouter.ai/api/v1"

    def __post_init__(self) -> None:
        if self.api_key is None:
            import os

            from agents.dotenv import load_dotenv

            load_dotenv()
            self.api_key = os.environ.get("OPENROUTER_API_KEY")
            if not self.api_key:
                raise RuntimeError(
                    "OPENROUTER_API_KEY not set -- put it in .env (see .env.example)"
                )

    def complete(self, system: str, user: str, max_retries: int = 3) -> str:
        import time

        import requests

        last_error: Exception | None = None
        for attempt in range(max_retries):
            try:
                resp = requests.post(
                    f"{self.base_url}/chat/completions",
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    json={
                        "model": self.model,
                        "messages": [
                            {"role": "system", "content": system},
                            {"role": "user", "content": user},
                        ],
                        "response_format": {"type": "json_object"},
                    },
                    timeout=60,
                )
                data = resp.json()
                if "choices" not in data:
                    # Free-tier models route through a shared, often-overloaded
                    # pool -- a 200 with no `choices` (provider error embedded
                    # in the body) is common enough to retry rather than raise.
                    last_error = RuntimeError(f"no choices in response: {data}")
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return data["choices"][0]["message"]["content"]
            except requests.RequestException as exc:
                last_error = exc
                time.sleep(1.5 * (attempt + 1))
        raise RuntimeError(f"OpenRouter request failed after {max_retries} attempts: {last_error}")


class Reasoner:
    def __init__(self, llm: LLMClient, kb: KnowledgeBase):
        self._llm = llm
        self._kb = kb

    def decide(self, snapshot: MetricSnapshot, config: AdaptationConfig) -> Optional[ActionObject]:
        """TODO (Person C, Day 5-6): this is a single-shot prompt for now.
        Extend to real tool-calling (the LLM explicitly invoking
        query_knowledge_base / query_world_model) once the basic loop
        works end-to-end. Returns None (rather than raising) if the LLM's
        response can't be parsed into a valid action -- a bad LLM
        response should never crash the Kernel's polling loop."""
        history = self._kb.recent(5)
        context = {
            "current_metrics": snapshot.to_dict(),
            "invariants": config.to_dict(),
            "recent_history": [h.to_dict() for h in history],
        }
        raw = self._llm.complete(SYSTEM_PROMPT, json.dumps(context))
        data = extract_json_object(raw)
        if data is None:
            logger.warning("could not parse LLM response as JSON: %r", raw)
            return None
        data.setdefault("proposed_by", "reasoner")
        try:
            return ActionObject.from_dict(data)
        except (KeyError, TypeError):
            logger.warning("LLM response missing required ActionObject fields: %r", data)
            return None
