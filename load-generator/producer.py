"""
Load Generator.

Publishes synthetic clickstream/IoT-style events to Kafka topic `events`.
A small HTTP control API lets the Control Room trigger scenarios at
runtime and lets the Execution Adapter throttle the rate (the
`throttle_producer` action).

Usage:
    python producer.py --pattern steady --kafka-host localhost:9092

Control API (default port 5001):
    POST /scenario   {"name": "burst"}     restart the clock on a scenario
    POST /throttle   {"rate": 0.5}         multiply target rate by 0.0-1.0
    GET  /status                            current scenario, rate, throttle
"""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
import uuid

from flask import Flask, jsonify, request
from kafka import KafkaProducer

from patterns import PATTERNS, SCENARIOS

TOPIC = "events"
TICK_S = 0.1

app = Flask(__name__)
_lock = threading.Lock()
_state = {
    "scenario": "steady",
    "scenario_started": time.time(),
    "throttle": 1.0,
    "target_rate": 0.0,
    "sent_total": 0,
}
_patterns = SCENARIOS


@app.route("/throttle", methods=["POST"])
def throttle():
    rate = float((request.get_json(silent=True) or {}).get("rate", 1.0))
    with _lock:
        _state["throttle"] = max(0.0, min(1.0, rate))
        return jsonify(_public_state())


@app.route("/scenario", methods=["POST"])
def scenario():
    name = (request.get_json(silent=True) or {}).get("name", "steady")
    if name not in _patterns:
        return jsonify({"error": f"unknown scenario {name!r}", "choices": list(_patterns)}), 400
    with _lock:
        _state["scenario"] = name
        _state["scenario_started"] = time.time()
        return jsonify(_public_state())


@app.route("/status", methods=["GET"])
def status():
    with _lock:
        return jsonify(_public_state())


def _public_state() -> dict:
    return {
        "scenario": _state["scenario"],
        "elapsed_s": round(time.time() - _state["scenario_started"], 1),
        "throttle": _state["throttle"],
        "target_rate": round(_state["target_rate"], 1),
        "sent_total": _state["sent_total"],
        "scenarios": list(_patterns),
    }


def make_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "ts": time.time(),
        "user_id": str(random.randint(1, 10_000)),
        "event_type": random.choice(["click", "view", "purchase", "sensor_reading"]),
        "value": round(random.uniform(0, 100), 2),
    }


def run(kafka_host: str, duration_s: float) -> None:
    producer = KafkaProducer(
        bootstrap_servers=kafka_host,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=20,
    )
    start = time.time()
    owed = 0.0  # fractional events carried between ticks
    last_log = start
    while not duration_s or time.time() - start < duration_s:
        tick_start = time.time()
        with _lock:
            fn = _patterns[_state["scenario"]]
            rate = max(0.0, fn(tick_start - _state["scenario_started"])) * _state["throttle"]
            _state["target_rate"] = rate
        owed += rate * TICK_S
        n = int(owed)
        owed -= n
        for _ in range(n):
            producer.send(TOPIC, make_event())
        with _lock:
            _state["sent_total"] += n
        if tick_start - last_log >= 10:
            print(f"[producer] {_public_state()}", flush=True)
            last_log = tick_start
        time.sleep(max(0.0, TICK_S - (time.time() - tick_start)))
    producer.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--pattern", choices=list(PATTERNS), default="steady")
    parser.add_argument("--kafka-host", default="localhost:9092")
    parser.add_argument("--duration-s", type=float, default=0.0, help="0 = run forever")
    parser.add_argument("--control-port", type=int, default=5001)
    args = parser.parse_args()

    # experiments/runner.py replays fixed patterns (burst starting at 30s),
    # the Control Room triggers scenarios that start immediately.
    _patterns = {**SCENARIOS, args.pattern: PATTERNS[args.pattern]}
    _state["scenario"] = args.pattern

    threading.Thread(
        target=lambda: app.run(host="127.0.0.1", port=args.control_port),
        daemon=True,
    ).start()
    run(args.kafka_host, args.duration_s)
