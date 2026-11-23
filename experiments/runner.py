"""
4-way experiment runner (Person A/B orchestration, Person C's utility
calc plugs in here).

Replays an identical scripted load pattern against each of the 4
configurations from PLAN.md and reports a utility score for each:

  1. none        - no adaptation at all: Load Generator + Spark job only,
                   no Kernel running.
  2. reactive    - Kernel, Fast Controller only (no Reasoner).
  3. full        - Kernel with Reasoner + Verifier.
  4. full_meta   - full system + Meta-Learner reflecting periodically.

Each run gets its own Knowledge Base and metrics-history file under
data/experiments/<config>/ so scores don't leak between configurations.
Requires: docker compose stack up (Gate 0), Spark streaming job already
submitted and running against it (see spark-job/streaming_job.py).

Usage:
    python -m experiments.runner --config reactive --pattern burst --duration-s 120
    python -m experiments.runner --config all --duration-s 120
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from agents.contracts import AdaptationConfig, ExperienceTuple, MetricSnapshot  # noqa: E402
from agents.knowledge_base import KnowledgeBase  # noqa: E402
from experiments.utility import total_utility  # noqa: E402

CONFIGURATIONS = ["none", "reactive", "full", "full_meta"]
REPO_ROOT = Path(__file__).resolve().parent.parent
LOAD_GEN_CONTROL_PORT = 5001
BASELINE_CONFIG = AdaptationConfig(
    lag_critical=300, batch_time_critical_ms=1000.0, max_executors=3, min_executors=1, cooldown_s=15
)


def _run_dir(name: str) -> Path:
    d = REPO_ROOT / "data" / "experiments" / name
    d.mkdir(parents=True, exist_ok=True)
    return d


def _reset_shared_state() -> None:
    """Shared files the Kernel/exporter read/write regardless of which
    configuration is running -- must be reset between runs so one
    configuration's history doesn't leak into the next."""
    (REPO_ROOT / "data" / "knowledge_base.jsonl").write_text("")
    (REPO_ROOT / "data" / "adaptation_config.json").write_text(json.dumps(BASELINE_CONFIG.to_dict()))
    subprocess.run(
        ["docker", "compose", "up", "-d", "--scale", "spark-worker=1", "spark-worker"],
        cwd=REPO_ROOT, capture_output=True, text=True, timeout=30,
    )


def _spawn(cmd: List[str], log_path: Path) -> subprocess.Popen:
    log_file = log_path.open("w")
    return subprocess.Popen(cmd, cwd=REPO_ROOT, stdout=log_file, stderr=subprocess.STDOUT)


def run_configuration(name: str, pattern: str, duration_s: float) -> dict:
    print(f"[runner] === configuration={name} pattern={pattern} duration={duration_s}s ===")
    run_dir = _run_dir(name)
    _reset_shared_state()

    processes: List[subprocess.Popen] = []
    try:
        processes.append(_spawn(
            [sys.executable, "-u", "load-generator/producer.py",
             "--pattern", pattern, "--duration-s", str(int(duration_s) + 20),
             "--control-port", str(LOAD_GEN_CONTROL_PORT)],
            run_dir / "producer.log",
        ))
        # give the producer's Flask control server a moment before the
        # exporter/kernel start depending on the rest of the pipeline
        time.sleep(2)

        # "metrics-exporter" has a hyphen, so it can't be a `-m` package
        # import target -- run it as a plain script instead (it inserts
        # the repo root onto sys.path itself for `agents.contracts`).
        processes.append(_spawn(
            [sys.executable, "-u", "metrics-exporter/exporter.py",
             "--interval-s", "5", "--history-path", str(run_dir / "metrics_history.jsonl")],
            run_dir / "exporter.log",
        ))

        if name != "none":
            kernel_cmd = [sys.executable, "-u", "-m", "agents.kernel"]
            if name in ("full", "full_meta"):
                kernel_cmd += ["--with-reasoner", "--reasoner-interval-s", "15"]
            processes.append(_spawn(kernel_cmd, run_dir / "kernel.log"))

        if name == "full_meta":
            processes.append(_spawn(
                [sys.executable, "-u", "-m", "agents.meta_learner", "--interval-s", "45"],
                run_dir / "meta_learner.log",
            ))

        print(f"[runner] {len(processes)} process(es) running, waiting {duration_s}s...")
        time.sleep(duration_s)

    finally:
        for p in processes:
            p.terminate()
        for p in processes:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()

    # archive this run's state before the next configuration resets it
    kb_src = REPO_ROOT / "data" / "knowledge_base.jsonl"
    if kb_src.exists():
        (run_dir / "knowledge_base.jsonl").write_text(kb_src.read_text())

    return _score(run_dir)


def _score(run_dir: Path) -> dict:
    snapshots: List[MetricSnapshot] = []
    history_file = run_dir / "metrics_history.jsonl"
    if history_file.exists():
        for line in history_file.read_text().splitlines():
            if line.strip():
                snapshots.append(MetricSnapshot.from_dict(json.loads(line)))

    experiences: List[ExperienceTuple] = []
    kb_file = run_dir / "knowledge_base.jsonl"
    if kb_file.exists():
        for line in kb_file.read_text().splitlines():
            if line.strip():
                experiences.append(ExperienceTuple.from_dict(json.loads(line)))

    utility = total_utility(snapshots, experiences, max_executors=BASELINE_CONFIG.max_executors)
    return {
        "utility": utility,
        "num_snapshots": len(snapshots),
        "num_decisions": len(experiences),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", choices=CONFIGURATIONS + ["all"], default="all")
    parser.add_argument("--pattern", default="burst")
    parser.add_argument("--duration-s", type=float, default=120.0)
    args = parser.parse_args()

    configs = CONFIGURATIONS if args.config == "all" else [args.config]
    results = {}
    for name in configs:
        results[name] = run_configuration(name, args.pattern, args.duration_s)

    print("\n--- Results ---")
    print(f"{'config':12s} {'utility':>8s} {'snapshots':>10s} {'decisions':>10s}")
    for name, r in results.items():
        print(f"{name:12s} {r['utility']:8.4f} {r['num_snapshots']:10d} {r['num_decisions']:10d}")


if __name__ == "__main__":
    main()
