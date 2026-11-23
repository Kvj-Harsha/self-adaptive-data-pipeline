"""
Load Generator (Person A, PLAN.md Day 3).

Publishes synthetic clickstream/IoT-style events to Kafka topic `events`
at a rate controlled by the selected pattern (see patterns.py). Also runs
a small Flask control endpoint so the Execution Adapter can throttle the
rate live (simulated backpressure) -- that's the `throttle_producer`
action in contracts.py.

Usage:
    python producer.py --pattern burst --kafka-host localhost:9092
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

from patterns import PATTERNS

TOPIC = "events"

app = Flask(__name__)
_throttle_factor = 1.0  # multiplier applied to the pattern's target rate
_lock = threading.Lock()


@app.route("/throttle", methods=["POST"])
def throttle():
    """Called by the Execution Adapter's `throttle_producer` action."""
    global _throttle_factor
    rate = float(request.json.get("rate", 1.0))
    with _lock:
        _throttle_factor = max(0.0, min(1.0, rate))
    return jsonify({"throttle_factor": _throttle_factor})


def make_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "ts": time.time(),
        "user_id": random.randint(1, 10_000),
        "event_type": random.choice(["click", "view", "purchase", "sensor_reading"]),
        "value": round(random.uniform(0, 100), 2),
    }


def run(pattern_name: str, kafka_host: str, duration_s: float) -> None:
    pattern_fn = PATTERNS[pattern_name]
    producer = KafkaProducer(
        bootstrap_servers=kafka_host,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    start = time.time()
    sent = 0
    while True:
        elapsed = time.time() - start
        if duration_s and elapsed > duration_s:
            break
        target_rate = pattern_fn(elapsed) * _throttle_factor
        if target_rate <= 0:
            time.sleep(0.5)
            continue
        producer.send(TOPIC, make_event())
        sent += 1
        if sent % 100 == 0:
            print(f"[producer] elapsed={elapsed:.0f}s sent={sent} target_rate={target_rate:.1f}/s")
        time.sleep(1.0 / target_rate)
    producer.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--pattern", choices=list(PATTERNS), default="steady")
    parser.add_argument("--kafka-host", default="localhost:9092")
    parser.add_argument("--duration-s", type=float, default=0.0, help="0 = run forever")
    parser.add_argument("--control-port", type=int, default=5001)
    args = parser.parse_args()

    flask_thread = threading.Thread(
        target=lambda: app.run(host="0.0.0.0", port=args.control_port),
        daemon=True,
    )
    flask_thread.start()

    run(args.pattern, args.kafka_host, args.duration_s)
