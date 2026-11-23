"""
Execution Adapter (Person B, wiring; Person A, Day 7-9 real hooks).

Translates an accepted ActionObject into a real command against the
running infra: scales the Spark worker pool via Docker Compose and
throttles the Load Generator via its HTTP control endpoint (see
load-generator/producer.py). Both are real calls against the local
docker-compose stack from PLAN.md, not stubs.
"""

from __future__ import annotations

import logging
import subprocess

import requests

from agents.contracts import ActionObject

logger = logging.getLogger("execution_adapter")

LOAD_GEN_CONTROL_URL = "http://localhost:5001"  # must match producer.py's --control-port


class ExecutionAdapter:
    def execute(self, action: ActionObject) -> None:
        handler = getattr(self, f"_{action.action}", None)
        if handler is None:
            logger.warning("no handler for action=%s", action.action)
            return
        handler(action)

    def _scale_spark_executors(self, action: ActionObject) -> None:
        """Scale the spark-worker service via `docker compose --scale`.
        Each worker is one executor in this single-core-per-worker setup
        (see docker-compose.yml's SPARK_WORKER_CORES)."""
        n = int(action.value)
        try:
            result = subprocess.run(
                ["docker", "compose", "up", "-d", "--scale", f"spark-worker={n}", "spark-worker"],
                capture_output=True, text=True, timeout=30,
            )
            if result.returncode != 0:
                logger.error("scale_spark_executors failed: %s", result.stderr.strip())
            else:
                logger.info("scale_spark_executors -> %d workers (%s)", n, action.reason)
        except subprocess.SubprocessError:
            logger.exception("scale_spark_executors subprocess failed")

    def _throttle_producer(self, action: ActionObject) -> None:
        """POST to the Load Generator's /throttle endpoint (see
        load-generator/producer.py). `action.value` is the throttle
        factor in [0, 1], same semantics the producer expects."""
        try:
            resp = requests.post(
                f"{LOAD_GEN_CONTROL_URL}/throttle",
                json={"rate": action.value},
                timeout=5,
            )
            resp.raise_for_status()
            logger.info("throttle_producer -> rate=%s (%s)", action.value, action.reason)
        except requests.RequestException:
            logger.exception("throttle_producer request failed")

    def _adjust_trigger_interval(self, action: ActionObject) -> None:
        """TODO (stretch goal): Structured Streaming's trigger interval
        can't be changed on a running query without restarting it --
        requires either resubmitting the job or switching to a
        Trigger.AvailableNow-style restart loop. Not required for the
        core gates."""
        logger.info("adjust_trigger_interval -> %sms (%s)", action.value, action.reason)

    def _rebalance_kafka_partitions(self, action: ActionObject) -> None:
        """Stretch goal (see PLAN.md) -- not required for the core gates."""
        logger.info("rebalance_kafka_partitions -> %s (%s)", action.value, action.reason)
