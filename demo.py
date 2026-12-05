"""
One-command launcher for the whole system.

    python demo.py up            # infra + Spark job + producer, exporter, agents, Control Room
    python demo.py down          # stop everything
    python demo.py status        # what's running
    python demo.py restart-spark # resubmit the Spark job (e.g. after changing WORK_FACTOR)

Tunables (environment or .env): WORK_FACTOR, MAX_OFFSETS_PER_TRIGGER,
BASE_RATE, BURST_RATE, SPARK_WORKER_MEMORY, LLM_MODEL, LLM_BUDGET_USD.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOG_DIR = ROOT / "data" / "logs"
PID_FILE = ROOT / "data" / "pids.json"
CONTROL_ROOM_URL = "http://localhost:8000"
IS_WINDOWS = os.name == "nt"

sys.path.insert(0, str(ROOT))
from agents.dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")

DEFAULTS = {
    "WORK_FACTOR": "9000",
    "MAX_OFFSETS_PER_TRIGGER": "6000",
    "TRIGGER_INTERVAL": "3 seconds",
}

SERVICES = {
    "producer": [sys.executable, "-u", "producer.py", "--pattern", "steady"],
    "exporter": [sys.executable, "-u", "metrics-exporter/exporter.py", "--interval-s", "2"],
    "kernel": [sys.executable, "-u", "-m", "agents.kernel"],
    "control-room": [sys.executable, "-u", "-m", "uvicorn", "control_room.server:app",
                     "--host", "127.0.0.1", "--port", "8000", "--log-level", "warning"],
}
SERVICE_CWD = {"producer": ROOT / "load-generator"}

# Self-hosted LLM on another machine (e.g. Ollama on a DGX): forward its port
# over SSH. Key-based auth only (BatchMode): a password prompt can't work here.
OLLAMA_SSH_HOST = os.environ.get("OLLAMA_SSH_HOST")
OLLAMA_HOST = os.environ.get("OLLAMA_HOST", "http://localhost:11434")
if OLLAMA_SSH_HOST:
    local_port = OLLAMA_HOST.rstrip("/").rsplit(":", 1)[-1]
    SERVICES = {
        "llm-tunnel": ["ssh", "-N", "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes",
                       "-o", "ServerAliveInterval=30", "-L", f"{local_port}:localhost:11434", OLLAMA_SSH_HOST],
        **SERVICES,
    }


def sh(*cmd: str, check: bool = True, quiet: bool = False, timeout: float = 600) -> subprocess.CompletedProcess:
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, env=env, timeout=timeout)
    if check and result.returncode != 0:
        sys.exit(f"command failed: {' '.join(cmd)}\n{result.stderr.strip()}")
    if not quiet and result.stdout.strip():
        print(result.stdout.strip())
    return result


def step(msg: str) -> None:
    print(f"\n==> {msg}", flush=True)


def wait_for(desc: str, predicate, timeout_s: float = 180, interval_s: float = 3) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval_s)
    sys.exit(f"timed out waiting for {desc}")


def _container_state(name: str) -> tuple[str, int]:
    r = sh("docker", "inspect", "-f", "{{.State.Status}} {{.State.ExitCode}}", name, check=False, quiet=True)
    parts = r.stdout.split()
    return (parts[0], int(parts[1])) if len(parts) == 2 else ("missing", -1)


def _http_ok(url: str) -> bool:
    import urllib.request

    try:
        with urllib.request.urlopen(url, timeout=2) as resp:
            return resp.status == 200
    except OSError:
        return False


def _setting(name: str) -> str:
    return os.environ.get(name, DEFAULTS.get(name, ""))


def submit_spark_job() -> None:
    sh("docker", "exec", "spark-master", "pkill", "-f", "streaming_job.py", check=False, quiet=True)
    time.sleep(3)
    env_args = []
    for name in ("WORK_FACTOR", "MAX_OFFSETS_PER_TRIGGER", "TRIGGER_INTERVAL"):
        env_args += ["-e", f"{name}={_setting(name)}"]
    submit = (
        "/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
        "--conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 "
        "--conf spark.executor.memory=768m "
        "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 "
        "/opt/spark/work-dir/spark-job/streaming_job.py "
        "> /opt/spark/work-dir/spark-job/job.log 2>&1"
    )
    sh("docker", "exec", "-d", *env_args, "spark-master", "bash", "-c", submit)
    print(f"submitted (WORK_FACTOR={_setting('WORK_FACTOR')}); log: spark-job/job.log")
    wait_for(
        "the Spark job's first batch",
        lambda: sh("docker", "exec", "redis", "redis-cli", "EXISTS", "bda:spark_progress",
                   check=False, quiet=True).stdout.strip() == "1",
        timeout_s=240,
    )


def reset_state() -> None:
    sh("docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", "/bda", check=False, quiet=True)
    sh("docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", "/bda", quiet=True)
    # dev only: the Spark containers run as a different user than the namenode
    sh("docker", "exec", "namenode", "hdfs", "dfs", "-chmod", "-R", "777", "/", quiet=True)
    sh("docker", "exec", "redis", "redis-cli", "FLUSHALL", quiet=True)
    for f in ("knowledge_base.jsonl", "adaptation_config.json"):
        (ROOT / "data" / f).unlink(missing_ok=True)


def _load_pids() -> dict:
    return json.loads(PID_FILE.read_text()) if PID_FILE.exists() else {}


def _alive(pid: int) -> bool:
    if IS_WINDOWS:
        r = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True)
        return str(pid) in r.stdout
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _kill(pid: int) -> None:
    if IS_WINDOWS:
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True)
    else:
        try:
            os.killpg(pid, signal.SIGTERM)
        except OSError:
            pass


def start_services(names) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    pids = _load_pids()
    for name in names:
        if name in pids and _alive(pids[name]):
            _kill(pids[name])
        log = (LOG_DIR / f"{name}.log").open("w")
        kwargs = {}
        if IS_WINDOWS:
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW
        else:
            kwargs["start_new_session"] = True
        proc = subprocess.Popen(SERVICES[name], cwd=SERVICE_CWD.get(name, ROOT), stdout=log,
                                stderr=subprocess.STDOUT, env=os.environ.copy(), **kwargs)
        pids[name] = proc.pid
        print(f"started {name:13s} pid={proc.pid}  log: data/logs/{name}.log")
    PID_FILE.write_text(json.dumps(pids, indent=2))


def stop_services() -> None:
    for name, pid in _load_pids().items():
        if _alive(pid):
            _kill(pid)
            print(f"stopped {name}")
    PID_FILE.unlink(missing_ok=True)


def cmd_up(args) -> None:
    step("Starting infrastructure (Kafka, ZooKeeper, Spark, Redis, HDFS)")
    sh("docker", "compose", "up", "-d", "--build", "--scale", "spark-worker=1", timeout=1200)
    wait_for("Kafka topic setup", lambda: _container_state("kafka-init") == ("exited", 0))
    hdfs_ready = lambda: "OFF" in sh("docker", "exec", "namenode", "hdfs", "dfsadmin", "-safemode",
                                     "get", check=False, quiet=True).stdout
    try:
        wait_for("HDFS", hdfs_ready, timeout_s=60)
    except SystemExit:
        if args.keep_data:
            raise
        # After an unclean Docker shutdown the namenode can wait forever for
        # blocks of old output; that output is about to be wiped anyway.
        print("HDFS still in safe mode (blocks from a previous run missing); forcing it off")
        sh("docker", "exec", "namenode", "hdfs", "dfsadmin", "-safemode", "leave", quiet=True)
        wait_for("HDFS", hdfs_ready, timeout_s=30)
    wait_for("Spark master", lambda: _http_ok("http://localhost:8080/json/"))

    if not args.keep_data:
        step("Resetting HDFS output, checkpoints, Redis and agent memory")
        reset_state()

    step("Submitting the Spark streaming job")
    submit_spark_job()

    if args.infra_only:
        stop_services()

    if OLLAMA_SSH_HOST:
        step(f"Opening SSH tunnel to the LLM on {OLLAMA_SSH_HOST}")
        start_services(["llm-tunnel"])
        wait_for(f"Ollama via {OLLAMA_HOST}", lambda: _http_ok(OLLAMA_HOST + "/api/version"), timeout_s=30, interval_s=1)

    if args.infra_only:
        print("\nInfrastructure, Spark job and LLM tunnel ready (no agents or UI started).")
        return

    step("Starting producer, metrics exporter, agents and Control Room")
    start_services([s for s in SERVICES if s != "llm-tunnel"])
    wait_for("the Control Room", lambda: _http_ok(CONTROL_ROOM_URL + "/api/health"), timeout_s=60, interval_s=1)

    print(f"\nReady. Control Room: {CONTROL_ROOM_URL}   Spark UI: http://localhost:8080")
    if not args.no_browser:
        webbrowser.open(CONTROL_ROOM_URL)


def cmd_down(args) -> None:
    step("Stopping local services")
    stop_services()
    step("Stopping infrastructure")
    sh("docker", "exec", "spark-master", "pkill", "-f", "streaming_job.py", check=False, quiet=True)
    sh("docker", "compose", "down", timeout=300)


def cmd_status(args) -> None:
    for name, pid in _load_pids().items():
        print(f"{name:13s} pid={pid:<7d} {'running' if _alive(pid) else 'STOPPED'}")
    sh("docker", "compose", "ps", "--format", "table {{.Name}}\t{{.Status}}")


def cmd_restart_spark(args) -> None:
    # Output and checkpoints must go together: the Parquet sink's own
    # _spark_metadata log remembers batch ids, and a fresh checkpoint restarts
    # them at 0, so the sink would silently skip every batch as "already
    # committed" and nothing would actually be processed.
    sh("docker", "exec", "spark-master", "pkill", "-f", "streaming_job.py", check=False, quiet=True)
    time.sleep(3)
    sh("docker", "exec", "namenode", "hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash",
       "/bda/checkpoints", "/bda/events", check=False, quiet=True)
    sh("docker", "exec", "redis", "redis-cli", "DEL", "bda:spark_progress", quiet=True)
    submit_spark_job()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    up = sub.add_parser("up")
    up.add_argument("--keep-data", action="store_true", help="don't wipe HDFS/Redis/agent memory")
    up.add_argument("--no-browser", action="store_true")
    up.add_argument("--infra-only", action="store_true",
                    help="only Docker services + Spark job (used by experiments/runner.py)")
    sub.add_parser("down")
    sub.add_parser("status")
    sub.add_parser("restart-spark")
    args = parser.parse_args()
    {"up": cmd_up, "down": cmd_down, "status": cmd_status, "restart-spark": cmd_restart_spark}[args.cmd](args)


if __name__ == "__main__":
    main()
