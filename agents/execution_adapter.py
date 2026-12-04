"""
Execution Adapter: turns an accepted ActionObject into a real command
against the running infrastructure -- `docker compose --scale` for Spark
workers, and the Load Generator's HTTP control API for throttling.
"""

from __future__ import annotations

import logging
import subprocess
import threading
import time
from pathlib import Path
from typing import Callable, Optional

import requests

from agents.contracts import ActionObject

logger = logging.getLogger("execution_adapter")

LOAD_GEN_CONTROL_URL = "http://127.0.0.1:5001"
REPO_ROOT = Path(__file__).resolve().parent.parent

Done = Callable[[bool, str], None]


class ExecutionAdapter:
    def __init__(self) -> None:
        self._scale_lock = threading.Lock()

    def execute(self, action: ActionObject, on_done: Optional[Done] = None) -> None:
        """Scaling runs in the background (a worker takes 10-20s to join), so
        the Kernel keeps ticking; on_done(ok, detail) fires when it finishes."""
        on_done = on_done or (lambda ok, detail: None)
        if action.action == "scale_spark_executors":
            threading.Thread(target=self._scale, args=(int(action.value), on_done), daemon=True).start()
        elif action.action == "throttle_producer":
            self._throttle(action.value, on_done)
        else:
            on_done(False, f"no handler for action={action.action}")

    def _scale(self, n: int, on_done: Done) -> None:
        if not self._scale_lock.acquire(blocking=False):
            on_done(False, "another scale operation is still in progress")
            return
        started = time.time()
        try:
            result = subprocess.run(
                ["docker", "compose", "up", "-d", "--no-recreate", "--scale", f"spark-worker={n}", "spark-worker"],
                cwd=REPO_ROOT, capture_output=True, text=True, timeout=120,
            )
            if result.returncode != 0:
                on_done(False, result.stderr.strip()[-300:])
            else:
                on_done(True, f"spark-worker scaled to {n} in {time.time() - started:.1f}s")
        except subprocess.SubprocessError as exc:
            on_done(False, repr(exc))
        finally:
            self._scale_lock.release()

    @staticmethod
    def _throttle(rate: float, on_done: Done) -> None:
        try:
            resp = requests.post(f"{LOAD_GEN_CONTROL_URL}/throttle", json={"rate": rate}, timeout=5)
            resp.raise_for_status()
            on_done(True, f"producer throttle set to {rate:g}")
        except requests.RequestException as exc:
            on_done(False, repr(exc))
