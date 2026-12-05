"""
Reasoner: LLM agent that proposes one adaptation action per call, given the
current metrics, the invariants and recent decision history.

Backends sit behind the LLMClient interface: OpenRouter (default) or a
local Ollama model. Every call's latency, token usage and dollar cost is
recorded, and a shared budget caps total LLM spend.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from typing import Optional, Protocol

from agents.contracts import ActionObject, AdaptationConfig, MetricSnapshot
from agents.knowledge_base import KnowledgeBase

logger = logging.getLogger("reasoner")

DEFAULT_MODEL = "anthropic/claude-haiku-5.5"

SYSTEM_PROMPT = """You are the Reasoner in a self-adaptive streaming data pipeline
(Kafka -> Spark Structured Streaming -> Redis + HDFS). You choose how many
Spark workers run and whether the producer is slowed down.

Goals, in priority order:
1. Keep kafka_lag below lag_critical (the SLA).
2. Don't shed load: a throttled producer delays real data; it is a stopgap.
3. Minimise cost: every worker costs money while it runs.

You receive raw metrics plus `facts` computed from them. Trust the facts
over your own arithmetic:
- lag_status: "ok" (under 30% of lag_critical), "elevated", or "critical".
- true_demand_events_per_s: what producers want to send, before any throttle.
- capacity_per_worker_estimate: events/s one worker handled when saturated
  (null until the pipeline has been under load once).
- workers_needed_estimate: workers that cover true demand with 20% headroom
  (null if capacity is unknown).

Guidelines (use judgment, and look at recent_decisions to avoid repeating
or reversing an action you just took):
- current_workers below min_executors (e.g. 0 after a crash): nothing is
  being processed, so scale UP to workers_needed_estimate (or min_executors).
- lag_status "critical": scale UP, to workers_needed_estimate + 1 to drain
  the backlog (or current + 1 if unknown), never above max_executors.
- Producer throttled, and current workers >= workers_needed_estimate, and
  lag not critical: restore it with throttle_producer value 1.0.
- lag_percent_of_critical below 10, producer not throttled, and
  workers_needed_estimate below the current worker count: scale DOWN by
  exactly one (capacity doesn't add up linearly, so step down gradually).
- Anything else, including unknown capacity with lag not critical: hold.

Respond with ONLY one JSON object, no markdown:
{"action": "scale_spark_executors" | "throttle_producer" | "hold",
 "value": <target worker count, or throttle factor 0-1, or null for hold>,
 "reason": "<one or two sentences citing the facts that drove the decision>"}"""

SATURATED_LAG_FRACTION = 0.3  # lag above this share of lag_critical means workers are busy

_JSON_OBJECT_RE = re.compile(r"\{.*\}", re.DOTALL)


def extract_json_object(raw: str) -> Optional[dict]:
    """Parse a JSON object from an LLM reply, tolerating markdown fences and
    surrounding prose."""
    text = raw.strip()
    if text.startswith("```"):
        text = text.strip("`")
        text = text.split("\n", 1)[-1] if "\n" in text else text
        if text.lower().startswith("json"):
            text = text[4:]
    try:
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        pass
    match = _JSON_OBJECT_RE.search(raw)
    if match:
        try:
            parsed = json.loads(match.group(0))
            return parsed if isinstance(parsed, dict) else None
        except json.JSONDecodeError:
            return None
    return None


@dataclass
class LLMCall:
    model: str
    latency_ms: float = 0.0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    cost_usd: float = 0.0
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in self.__dict__.items()}


class BudgetExceeded(RuntimeError):
    pass


class Budget:
    """Running LLM spend, shared through Redis by every agent and visible in
    the Control Room. Refuses calls once LLM_BUDGET_USD is reached."""

    SPENT_KEY = "bda:llm:spent_usd"
    CALLS_KEY = "bda:llm:calls"
    TOKENS_KEY = "bda:llm:tokens"

    def __init__(self, redis_client, limit_usd: Optional[float] = None):
        self._r = redis_client
        self.limit_usd = limit_usd if limit_usd is not None else float(os.environ.get("LLM_BUDGET_USD", "15"))

    def spent(self) -> float:
        return float(self._r.get(self.SPENT_KEY) or 0.0)

    def check(self) -> None:
        if self.spent() >= self.limit_usd:
            raise BudgetExceeded(f"LLM budget of ${self.limit_usd:.2f} reached")

    def record(self, call: LLMCall) -> None:
        pipe = self._r.pipeline()
        pipe.incrbyfloat(self.SPENT_KEY, call.cost_usd)
        pipe.incr(self.CALLS_KEY)
        pipe.incrby(self.TOKENS_KEY, call.prompt_tokens + call.completion_tokens)
        pipe.execute()


class LLMClient(Protocol):
    model: str
    last_call: Optional[LLMCall]

    def complete(self, system: str, user: str) -> str:
        ...


@dataclass
class OllamaClient:
    """Self-hosted backend (e.g. Ollama on a GPU box reached through an SSH
    tunnel): no API key, no per-call cost."""

    model: str = field(default_factory=lambda: os.environ.get("LLM_MODEL", "llama3.1:latest"))
    host: str = field(default_factory=lambda: os.environ.get("OLLAMA_HOST", "http://localhost:11434"))
    budget: Optional[Budget] = None
    last_call: Optional[LLMCall] = None

    def complete(self, system: str, user: str) -> str:
        import requests

        started = time.time()
        try:
            resp = requests.post(
                f"{self.host}/api/chat",
                json={
                    "model": self.model,
                    "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                    "format": "json",
                    "stream": False,
                    "keep_alive": "30m",  # stay loaded between decisions; a cold load takes seconds
                    "options": {"temperature": 0},
                },
                timeout=120,
            )
            resp.raise_for_status()
        except requests.RequestException as exc:
            self.last_call = LLMCall(model=self.model, latency_ms=(time.time() - started) * 1000, error=repr(exc))
            raise RuntimeError(f"Ollama at {self.host} failed: {exc}") from exc
        data = resp.json()
        self.last_call = LLMCall(
            model=self.model,
            latency_ms=(time.time() - started) * 1000,
            prompt_tokens=data.get("prompt_eval_count", 0),
            completion_tokens=data.get("eval_count", 0),
        )
        if self.budget is not None:
            self.budget.record(self.last_call)
        return data["message"]["content"]


@dataclass
class OpenRouterClient:
    """OpenRouter's OpenAI-compatible API. The key comes from the environment
    (.env), never from source."""

    model: str = field(default_factory=lambda: os.environ.get("LLM_MODEL", DEFAULT_MODEL))
    api_key: Optional[str] = None
    base_url: str = "https://openrouter.ai/api/v1"
    budget: Optional[Budget] = None
    last_call: Optional[LLMCall] = None

    def __post_init__(self) -> None:
        if self.api_key is None:
            from agents.dotenv import load_dotenv

            load_dotenv()
            self.api_key = os.environ.get("OPENROUTER_API_KEY")
        if not self.api_key:
            raise RuntimeError("OPENROUTER_API_KEY not set -- put it in .env (see .env.example)")

    def complete(self, system: str, user: str, max_retries: int = 3) -> str:
        import requests

        if self.budget is not None:
            self.budget.check()
        started = time.time()
        last_error: str = ""
        for attempt in range(max_retries):
            try:
                resp = requests.post(
                    f"{self.base_url}/chat/completions",
                    headers={"Authorization": f"Bearer {self.api_key}"},
                    json={
                        "model": self.model,
                        "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                        "temperature": 0,
                        "max_tokens": 400,
                        "response_format": {"type": "json_object"},
                        "usage": {"include": True},
                    },
                    timeout=60,
                )
                data = resp.json()
                if resp.status_code in (401, 402, 403):
                    raise RuntimeError(f"OpenRouter {resp.status_code}: {data.get('error', {}).get('message', data)}")
                if "choices" not in data:
                    # Overloaded providers sometimes return 200 with an error
                    # body instead of choices; worth a retry.
                    last_error = f"no choices in response: {data.get('error', data)}"
                    time.sleep(1.5 * (attempt + 1))
                    continue
                usage = data.get("usage") or {}
                self.last_call = LLMCall(
                    model=self.model,
                    latency_ms=(time.time() - started) * 1000,
                    prompt_tokens=int(usage.get("prompt_tokens", 0)),
                    completion_tokens=int(usage.get("completion_tokens", 0)),
                    cost_usd=float(usage.get("cost") or 0.0),
                )
                if self.budget is not None:
                    self.budget.record(self.last_call)
                return data["choices"][0]["message"]["content"] or ""
            except requests.RequestException as exc:
                last_error = repr(exc)
                time.sleep(1.5 * (attempt + 1))
        self.last_call = LLMCall(model=self.model, latency_ms=(time.time() - started) * 1000, error=last_error)
        raise RuntimeError(f"OpenRouter request failed after {max_retries} attempts: {last_error}")


class Reasoner:
    def __init__(self, llm: LLMClient, kb: KnowledgeBase, capacity_per_worker: Optional[float] = None):
        self._llm = llm
        self._kb = kb
        self._capacity = capacity_per_worker

    @property
    def last_call(self) -> Optional[LLMCall]:
        return self._llm.last_call

    @property
    def capacity_per_worker(self) -> Optional[float]:
        return self._capacity

    def observe(self, snapshot: MetricSnapshot, config: AdaptationConfig) -> None:
        """Called on every Kernel tick. A worker's capacity can only be seen
        while it's saturated (a calm pipeline processes just what arrives), so
        learn it from snapshots taken under backlog.

        Batches right after a worker (re)starts are slow while it warms up,
        and the backlog makes them look saturated: such samples would make
        capacity look tiny and trigger pointless scale-ups. So implausibly
        low samples are skipped and the estimate is a slowly decaying max."""
        if (
            snapshot.kafka_lag <= SATURATED_LAG_FRACTION * config.lag_critical
            or snapshot.spark_executor_count <= 0
            or snapshot.spark_processed_rate <= 0
        ):
            return
        estimate = snapshot.spark_processed_rate / snapshot.spark_executor_count
        if self._capacity is None:
            if snapshot.spark_processed_rate >= 0.5 * snapshot.producer_rate:
                self._capacity = estimate
        elif estimate >= 0.5 * self._capacity:
            self._capacity = max(estimate, 0.99 * self._capacity)

    def facts(self, snapshot: MetricSnapshot, config: AdaptationConfig) -> dict:
        lag_pct = 100 * snapshot.kafka_lag / max(config.lag_critical, 1)
        status = "critical" if lag_pct >= 100 else "elevated" if lag_pct >= 100 * SATURATED_LAG_FRACTION else "ok"
        throttle = snapshot.producer_throttle
        demand = snapshot.producer_rate / throttle if throttle > 0 else snapshot.producer_rate
        needed = None
        if self._capacity:
            needed = math.ceil(demand * 1.2 / self._capacity)
            needed = min(max(needed, config.min_executors), config.max_executors)
        return {
            "lag_percent_of_critical": round(lag_pct),
            "lag_status": status,
            "producer_throttled": throttle < 1.0,
            "true_demand_events_per_s": round(demand),
            "capacity_per_worker_estimate": round(self._capacity) if self._capacity else None,
            "workers_needed_estimate": needed,
            "current_workers": snapshot.spark_executor_count,
        }

    def decide(self, snapshot: MetricSnapshot, config: AdaptationConfig) -> Optional[ActionObject]:
        """Single-shot prompt. Returns None if the reply can't be parsed into
        a valid action -- a bad LLM reply must never crash the Kernel."""
        context = {
            "facts": self.facts(snapshot, config),
            "current_metrics": {k: (round(v, 1) if isinstance(v, float) else v)
                                for k, v in snapshot.to_dict().items() if k != "ts"},
            "invariants": {k: v for k, v in config.to_dict().items() if k != "updated_at"},
            "recent_decisions": [
                {"seconds_ago": round(snapshot.ts - h.ts), **{k: h.decision.to_dict()[k] for k in ("action", "value", "proposed_by")}}
                for h in self._kb.recent(6)
            ],
        }
        raw = self._llm.complete(SYSTEM_PROMPT, json.dumps(context))
        data = extract_json_object(raw)
        if data is None:
            logger.warning("could not parse LLM response as JSON: %r", raw)
            return None
        if data.get("action") == "hold" or data.get("value") is None:
            # A hold is expressed as "keep the current worker count", which the
            # Kernel recognises as a no-op.
            data = {**data, "action": "scale_spark_executors", "value": snapshot.spark_executor_count}
        data["proposed_by"] = "reasoner"
        try:
            action = ActionObject.from_dict(data)
        except (KeyError, TypeError, ValueError):
            logger.warning("LLM response missing required ActionObject fields: %r", data)
            return None
        floor = snapshot.spark_executor_count - 1
        if action.action == "scale_spark_executors" and 0 < floor and action.value < floor:
            action.value = float(floor)
            action.reason += " (scale-in limited to one worker per step)"
        return action
