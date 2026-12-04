"""
Experiment runner: replays the same scripted load against each agent
configuration and scores it with experiments/utility.py.

    none       no adaptation (agents observe only)
    reactive   Fast Controller only
    full       Fast Controller + LLM Reasoner + Verifier
    full_meta  full + Meta-Learner

Requires the infrastructure and Spark job (python demo.py up --infra-only);
the runner starts its own producer, exporter and kernel. Between runs it
scales back to one worker and waits for the backlog to drain, so every
configuration starts from the same state.

    python -m experiments.runner --config all --duration-s 180
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import List

import redis

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from agents import events  # noqa: E402
from agents.contracts import AdaptationConfig, ExperienceTuple, MetricSnapshot  # noqa: E402
from experiments.utility import avg_cost, oscillation_rate, sla_violation_rate, total_utility  # noqa: E402

CONFIGURATIONS = {
    "none": ("off", False),
    "reactive": ("reactive", False),
    "full": ("full", False),
    "full_meta": ("full", True),
}
OUT = ROOT / "data" / "experiments"
BASELINE = AdaptationConfig()


def _spawn(cmd: List[str], log: Path, cwd: Path = ROOT) -> subprocess.Popen:
    return subprocess.Popen(cmd, cwd=cwd, stdout=log.open("w"), stderr=subprocess.STDOUT)


def _stop(procs: List[subprocess.Popen]) -> None:
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()


def _latest(r: redis.Redis) -> MetricSnapshot | None:
    raw = r.get("bda:metrics:latest")
    return MetricSnapshot.from_dict(json.loads(raw)) if raw else None


def _scale(n: int) -> None:
    subprocess.run(["docker", "compose", "up", "-d", "--scale", f"spark-worker={n}", "spark-worker"],
                   cwd=ROOT, capture_output=True, timeout=120)


def _reset(r: redis.Redis, pattern: str) -> None:
    """Drain any backlog with extra capacity, then return to one worker."""
    print("[runner] draining backlog and resetting to 1 worker...", flush=True)
    _scale(3)
    deadline = time.time() + 300
    while time.time() < deadline:
        s = _latest(r)
        if s and s.kafka_lag < 1000 and time.time() - s.ts < 10:
            break
        time.sleep(3)
    _scale(1)
    time.sleep(15)
    (ROOT / "data" / "knowledge_base.jsonl").write_text("")
    (ROOT / "data" / "adaptation_config.json").write_text(json.dumps(BASELINE.to_dict()))


def run_configuration(r: redis.Redis, name: str, pattern: str, duration_s: float) -> dict:
    mode, meta = CONFIGURATIONS[name]
    run_dir = OUT / name
    run_dir.mkdir(parents=True, exist_ok=True)
    print(f"[runner] === {name} (mode={mode}, meta={meta}) pattern={pattern} {duration_s:.0f}s ===", flush=True)

    r.set(events.MODE_KEY, mode)
    r.set(events.META_KEY, "1" if meta else "0")
    procs = [_spawn([sys.executable, "-u", "producer.py", "--pattern", pattern],
                    run_dir / "producer.log", cwd=ROOT / "load-generator")]
    time.sleep(2)
    procs.append(_spawn([sys.executable, "-u", "-m", "agents.kernel", "--meta-interval-s", "60"],
                        run_dir / "kernel.log"))
    started = time.time()
    try:
        time.sleep(duration_s)
    finally:
        _stop(procs)
    ended = time.time()

    history = [json.loads(x) for x in r.lrange("bda:metrics:history", 0, -1)]
    snapshots = [MetricSnapshot.from_dict(h) for h in history if started <= h["ts"] <= ended]
    kb = ROOT / "data" / "knowledge_base.jsonl"
    experiences = [ExperienceTuple.from_dict(json.loads(line)) for line in kb.read_text().splitlines() if line.strip()]
    (run_dir / "metrics_history.jsonl").write_text("\n".join(json.dumps(s.to_dict()) for s in snapshots))
    (run_dir / "knowledge_base.jsonl").write_text(kb.read_text())

    return {
        "utility": total_utility(snapshots, experiences, BASELINE.max_executors),
        "sla_violation": sla_violation_rate(snapshots),
        "avg_workers": avg_cost(snapshots, BASELINE.max_executors) * BASELINE.max_executors,
        "oscillation": oscillation_rate(experiences),
        "peak_lag": max((s.kafka_lag for s in snapshots), default=0),
        "decisions": len(experiences),
        "snapshots": len(snapshots),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", choices=list(CONFIGURATIONS) + ["all"], default="all")
    parser.add_argument("--pattern", default="burst", help="burst = 30s steady, 60s burst, then steady")
    parser.add_argument("--duration-s", type=float, default=180.0)
    args = parser.parse_args()

    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    exporter = _spawn([sys.executable, "-u", "metrics-exporter/exporter.py", "--interval-s", "2"],
                      ROOT / "data" / "logs" / "runner-exporter.log")
    results = {}
    try:
        time.sleep(5)
        for name in (CONFIGURATIONS if args.config == "all" else [args.config]):
            _reset(r, args.pattern)
            results[name] = run_configuration(r, name, args.pattern, args.duration_s)
    finally:
        _stop([exporter])

    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "results.json").write_text(json.dumps(results, indent=2))
    print("\n| config | utility | SLA violations | peak lag | avg workers | decisions |")
    print("|---|---|---|---|---|---|")
    for name, m in results.items():
        print(f"| {name} | {m['utility']:.3f} | {m['sla_violation']:.0%} | {m['peak_lag']:,} | "
              f"{m['avg_workers']:.2f} | {m['decisions']} |")


if __name__ == "__main__":
    main()
