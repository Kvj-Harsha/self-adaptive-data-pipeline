"""
Control Room: live web UI for the pipeline and its agents.

    uvicorn control_room.server:app --port 8000     (or: python demo.py up)

Streams metrics, agent events and system status over Server-Sent Events,
and exposes the operator controls: load scenarios, agent mode, and fault
injection (kill a worker, send an unsafe action through the Verifier).
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from pathlib import Path
from typing import Optional

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from agents import events
from agents.contracts import SLA_LAG_THRESHOLD, ActionObject, MetricSnapshot
from agents.meta_learner import load_config
from agents.reasoner import Budget
from agents.verifier import Verifier

ROOT = Path(__file__).resolve().parent.parent
STATIC = Path(__file__).resolve().parent / "static"
PRODUCER_URL = "http://127.0.0.1:5001"
SPARK_MASTER_URL = "http://localhost:8080/json/"
NAMENODE_JMX = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"
METRICS_KEY = "bda:metrics:latest"
METRICS_HISTORY_KEY = "bda:metrics:history"

app = FastAPI(title="Self-Adaptive Pipeline Control Room")
r = aioredis.Redis(host="localhost", port=6379, decode_responses=True)
http = httpx.AsyncClient(timeout=2.0)


async def _json(url: str) -> Optional[dict]:
    try:
        resp = await http.get(url)
        resp.raise_for_status()
        return resp.json()
    except (httpx.HTTPError, ValueError):
        return None


def _worker_containers() -> list[dict]:
    result = subprocess.run(
        ["docker", "ps", "-a", "--filter", "label=com.docker.compose.service=spark-worker",
         "--format", "{{.Names}}|{{.State}}"],
        capture_output=True, text=True, timeout=10,
    )
    out = []
    for line in result.stdout.splitlines():
        name, _, state = line.partition("|")
        out.append({"name": name, "state": state})
    return sorted(out, key=lambda c: c["name"])


async def system_status() -> dict:
    spark, producer, hdfs, containers = await asyncio.gather(
        _json(SPARK_MASTER_URL), _json(f"{PRODUCER_URL}/status"), _json(NAMENODE_JMX),
        asyncio.to_thread(_worker_containers),
    )
    heartbeat = await r.get(events.HEARTBEAT_KEY)
    heartbeat = json.loads(heartbeat) if heartbeat else None
    metrics = await r.get(METRICS_KEY)
    metrics_age = time.time() - json.loads(metrics)["ts"] if metrics else None
    spent, calls, tokens = await r.mget(Budget.SPENT_KEY, Budget.CALLS_KEY, Budget.TOKENS_KEY)

    alive_workers = [w for w in (spark or {}).get("workers", []) if w.get("state") == "ALIVE"]
    apps = (spark or {}).get("activeapps", [])
    running = [c for c in containers if c["state"] == "running"]
    hdfs_state = ((hdfs or {}).get("beans") or [{}])[0].get("State")

    return {
        "ts": time.time(),
        "health": {
            "kafka": metrics_age is not None and metrics_age < 10,
            "spark": bool(apps),
            "redis": True,
            "hdfs": hdfs_state == "active",
            "producer": producer is not None,
            "agents": heartbeat is not None and time.time() - heartbeat["ts"] < 15,
        },
        "workers": {
            "alive": len(alive_workers),
            "containers": [
                {"name": c["name"].replace("bda-", ""), "state": c["state"]} for c in containers
            ],
            "joining": max(0, len(running) - len(alive_workers)),
            "app_cores": apps[0].get("cores", 0) if apps else 0,
        },
        "producer": producer,
        "agents": heartbeat,
        "llm": {
            "spent_usd": float(spent or 0.0),
            "calls": int(calls or 0),
            "tokens": int(tokens or 0),
            "budget_usd": Budget(None).limit_usd,
        },
        "sla_lag": SLA_LAG_THRESHOLD,
    }


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/api/health")
async def health() -> dict:
    await r.ping()
    return {"ok": True}


@app.get("/api/state")
async def state() -> dict:
    history = [json.loads(x) for x in await r.lrange(METRICS_HISTORY_KEY, -300, -1)]
    recent = await r.xrevrange(events.EVENTS_KEY, count=60)
    return {
        "history": history,
        "events": [{"id": i, **json.loads(f["data"])} for i, f in reversed(recent)],
        "status": await system_status(),
    }


@app.get("/api/stream")
async def stream() -> StreamingResponse:
    async def gen():
        last_event_id = "$"
        last_metrics_ts = 0.0
        last_status = 0.0
        while True:
            raw = await r.get(METRICS_KEY)
            if raw:
                m = json.loads(raw)
                if m["ts"] != last_metrics_ts:
                    last_metrics_ts = m["ts"]
                    yield f"event: metrics\ndata: {raw}\n\n"
            entries = await r.xread({events.EVENTS_KEY: last_event_id}, count=50, block=1000)
            for _, items in entries or []:
                for event_id, fields in items:
                    last_event_id = event_id
                    yield f"event: agent\ndata: {json.dumps({'id': event_id, **json.loads(fields['data'])})}\n\n"
            if time.time() - last_status >= 2:
                last_status = time.time()
                yield f"event: status\ndata: {json.dumps(await system_status())}\n\n"

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


class ScenarioIn(BaseModel):
    name: str


@app.post("/api/scenario")
async def scenario(body: ScenarioIn) -> dict:
    try:
        resp = await http.post(f"{PRODUCER_URL}/scenario", json={"name": body.name})
    except httpx.HTTPError as exc:
        raise HTTPException(503, f"producer unreachable: {exc}")
    if resp.status_code != 200:
        raise HTTPException(resp.status_code, resp.json().get("error", "scenario rejected"))
    await asyncio.to_thread(events.publish, _sync_redis(), "operator", "scenario",
                            detail=f"load scenario -> {body.name}", value=body.name)
    return resp.json()


class ModeIn(BaseModel):
    mode: Optional[str] = None
    meta: Optional[bool] = None


@app.post("/api/mode")
async def mode(body: ModeIn) -> dict:
    if body.mode is not None:
        if body.mode not in events.MODES:
            raise HTTPException(400, f"mode must be one of {events.MODES}")
        await r.set(events.MODE_KEY, body.mode)
    if body.meta is not None:
        await r.set(events.META_KEY, "1" if body.meta else "0")
    current = {"mode": await r.get(events.MODE_KEY), "meta": await r.get(events.META_KEY) == "1"}
    await asyncio.to_thread(events.publish, _sync_redis(), "operator", "mode",
                            detail=f"agents -> {current['mode']}" + (", meta-learner on" if current["meta"] else ""),
                            **current)
    return current


@app.post("/api/fault/kill-worker")
async def kill_worker() -> dict:
    running = [c for c in await asyncio.to_thread(_worker_containers) if c["state"] == "running"]
    if not running:
        raise HTTPException(409, "no running spark-worker to kill")
    victim = running[-1]["name"]
    result = await asyncio.to_thread(
        subprocess.run, ["docker", "kill", victim], capture_output=True, text=True, timeout=20
    )
    if result.returncode != 0:
        raise HTTPException(500, result.stderr.strip())
    await asyncio.to_thread(events.publish, _sync_redis(), "operator", "fault",
                            detail=f"killed {victim.replace('bda-', '')} (simulated node failure)")
    return {"killed": victim}


class UnsafeIn(BaseModel):
    kind: str = "over_provision"


UNSAFE_ACTIONS = {
    "over_provision": lambda s: ActionObject(
        "scale_spark_executors", 10, "operator test: request 10 executors", "operator"),
    "scale_down_under_load": lambda s: ActionObject(
        "scale_spark_executors", max(0, s.spark_executor_count - 1),
        "operator test: remove a worker regardless of load", "operator"),
    "invalid_throttle": lambda s: ActionObject(
        "throttle_producer", 0.0, "operator test: stop the producer entirely", "operator"),
}


@app.post("/api/fault/unsafe-action")
async def unsafe_action(body: UnsafeIn) -> dict:
    """Dry-run: sent through the real Verifier, never executed."""
    if body.kind not in UNSAFE_ACTIONS:
        raise HTTPException(400, f"kind must be one of {list(UNSAFE_ACTIONS)}")
    raw = await r.get(METRICS_KEY)
    if not raw:
        raise HTTPException(409, "no metrics yet")
    snapshot = MetricSnapshot.from_dict(json.loads(raw))
    action = UNSAFE_ACTIONS[body.kind](snapshot)
    # A fresh Verifier has no cooldown history, so this tests the invariants alone.
    result = Verifier().verify(action, load_config(ROOT / "data" / "adaptation_config.json"), snapshot)
    await asyncio.to_thread(
        events.publish, _sync_redis(), "operator", "rejected" if not result.accepted else "dry_run",
        action=action.action, value=action.value, reason=action.reason,
        verdict="accepted" if result.accepted else "rejected", verdict_reason=result.reason,
        detail="injected unsafe action (dry run, never executed)",
    )
    return {"accepted": result.accepted, "reason": result.reason}


_sync = None


def _sync_redis():
    global _sync
    if _sync is None:
        import redis

        _sync = redis.Redis(host="localhost", port=6379, decode_responses=True)
    return _sync
