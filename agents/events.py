"""
Agent event stream: every proposal, Verifier verdict, execution result,
LLM call, config change and operator action is appended to a capped Redis
stream that the Control Room tails live.
"""

from __future__ import annotations

import json
import time
from typing import Any

EVENTS_KEY = "bda:events"
MAX_EVENTS = 1000

MODE_KEY = "bda:control:mode"        # off | reactive | full
META_KEY = "bda:control:meta"        # "1" enables the Meta-Learner
HEARTBEAT_KEY = "bda:kernel:heartbeat"
MODES = ("off", "reactive", "full")


def publish(redis_client, layer: str, kind: str, **fields: Any) -> None:
    event = {"ts": time.time(), "layer": layer, "kind": kind, **fields}
    redis_client.xadd(EVENTS_KEY, {"data": json.dumps(event, default=str)},
                      maxlen=MAX_EVENTS, approximate=True)
