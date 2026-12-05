# Self-Adaptive Agentic Data Pipeline

A real **Kafka → Spark Structured Streaming → Redis + HDFS** pipeline that keeps itself
healthy. A 3-layer multi-agent system watches it live, slows the producer or adds Spark
workers when a traffic burst hits, scales back down when it passes, and runs every action
through a safety Verifier first. A live **Control Room** UI shows every metric and every
decision as it happens, and lets you trigger bursts and inject faults.

![Control Room during a burst](docs/control-room.png)

*The Control Room 46 s into a burst in Full mode. The LLM Reasoner (qwen3-coder-next,
self-hosted on a DGX Spark) has scaled to 2 workers, and its feed cards explain each
decision, e.g. holding steady "to avoid oscillation while waiting for metrics to stabilize".*

## How it works

```mermaid
flowchart LR
    P[Load generator<br/>steady / burst / spike] --> K[(Kafka<br/>6 partitions)]
    K --> S[Spark Structured Streaming<br/>1-3 workers]
    S --> R[(Redis<br/>live metrics)]
    S --> H[(HDFS<br/>Parquet archive)]

    subgraph Agents
        FC[Fast Controller<br/>rules, every 2 s]
        RE[Reasoner<br/>LLM, every ~12 s]
        ML[Meta-Learner<br/>LLM, every ~90 s]
        V{Verifier}
    end

    X[Metrics exporter] --> FC & RE
    FC & RE --> V
    V -- approved --> EA[Execution adapter]
    EA -- throttle --> P
    EA -- docker compose scale --> S
    ML -. retunes thresholds .-> FC
    UI[Control Room] <-. live stream .-> Agents
```

Every two seconds the kernel runs one loop: **observe → decide → verify → act → remember**.

| Layer | Speed | What it does |
|---|---|---|
| **Fast Controller** | every 2 s | Pure rules. Halves the producer rate when Kafka lag passes `lag_critical`, adds a worker when batches overrun, restores full rate once lag clears, and restores the minimum worker count after a crash. |
| **Reasoner** | every ~12 s | An LLM (self-hosted via Ollama, or any OpenRouter model) chooses the worker count, lifts a throttle or holds, and explains every decision in words. It is the only layer that scales *down* to save cost, one worker at a time. |
| **Meta-Learner** | every ~90 s | An LLM reviews the decision history and retunes thresholds such as `lag_critical` and `cooldown_s`, within hard-coded bounds. |
| **Verifier** | every action | Rejects anything outside 1-3 workers, any scale-in while lag is above 10% of `lag_critical`, scaling during the 20 s cooldown, and invalid throttle values, whoever proposed it. |

LLM calls run in a background thread, so a slow model never delays the 2 s reflex. A small
model given raw metrics misreads them (it called a lag of 345 "high"), so the Reasoner also
receives **derived facts**: lag as a share of the limit, true demand before any throttle, a
per-worker capacity it learns while the pipeline is saturated, and the workers needed. On 9
scripted scenarios this lifted `qwen3-coder-next` from 60% to 89% correct decisions and
`llama3.1:8b` from 20% to 67%, at about 2 s per decision.

Scaling is real: an approved action runs `docker compose up --scale spark-worker=N`, and
the new container registers with the Spark master. Kafka lag is measured as Kafka's end
offset minus the offsets of the last batch Spark *completed*. The Spark job publishes those
itself, since Structured Streaming doesn't commit to a Kafka consumer group.

## Quickstart

Requirements: Docker Desktop (8 GB of memory for containers is enough) and Python 3.11.

```bash
pip install -r requirements.txt
cp .env.example .env          # choose an LLM backend (below)
python demo.py up             # containers, Spark job, agents, Control Room; opens the browser
```

The Control Room is at http://localhost:8000 and the Spark UI at http://localhost:8080.
`python demo.py status` shows what's running and `python demo.py down` stops everything.

**LLM backend** (set in `.env`):
- **Self-hosted Ollama** (what we use): `LLM_BACKEND=ollama`, `LLM_MODEL=qwen3-coder-next:latest`.
  If Ollama runs on another machine, set `OLLAMA_SSH_HOST` to its SSH host (key-based login)
  and `demo.py up` opens the tunnel itself. No API key, no per-call cost.
- **OpenRouter**: `LLM_BACKEND=openrouter` plus `OPENROUTER_API_KEY`; spend is capped by `LLM_BUDGET_USD`.

Without any LLM, the Reactive mode and the Verifier still work.

## Demo in six steps

1. **Calm start**: steady load (150 events/s), one worker, everything green.
2. **Agents → Off, then Burst**: 900 events/s arrive, one worker manages about 650/s, and lag climbs past the red SLA line.
3. **Agents → Full**: the Fast Controller throttles within seconds, the Reasoner scales to 3 workers with a written reason, and lag drains (in a live run: throttle at +11 s, 3 workers at +19 s, full rate restored at +35 s).
4. **Burst ends**: the Reasoner steps back down 3 → 2 → 1 so idle workers stop costing money.
5. **Unsafe: 10 workers**: the action goes through the real Verifier and is rejected, with the reason shown.
6. **Kill a worker**: simulated node failure; the Fast Controller restores the minimum worker count within about 4 s.

## Results

Same scripted load for each configuration (30 s steady, 90 s burst at 900 events/s, then
steady), one 180 s run each on a laptop, LLM on a DGX Spark:

| Configuration | Utility | SLA violations | Peak lag | Avg workers | Events held back by throttling |
|---|---|---|---|---|---|
| No adaptation | 0.689 | 42% | 22,542 | 1.00 | 0 |
| Reactive (Fast Controller) | 0.872 | 6% | 8,280 | 1.00 | 15,924 (42 s) |
| Full (+ LLM Reasoner, Verifier) | 0.839 | 6% | 9,990 | 1.33 | 6,315 (14 s) |
| Full + Meta-Learner | 0.791 | 4% | 9,675 | 1.87 | 6,312 (14 s) |

Every adaptive configuration cuts SLA violations (lag above 7,000) from 42% of the run to
4-6%. The utility score favours Reactive because it never pays for a worker, but it keeps
lag down by throttling the producer, holding back 2.5 times more data at the source; the
utility function doesn't price that delay. The LLM configurations add capacity instead and
release it once the burst passes. With one run each, the differences between the adaptive
configurations are within run-to-run noise. The Reasoner answered in a median of 2.3 s
(94 calls).

Capacity at the default calibration: one worker processes about 650 events/s, three about
1,000-1,200 events/s, so a burst genuinely needs scaling. Both are tunable through
`WORK_FACTOR` and `BURST_RATE` in `.env`.

To reproduce (none / reactive / full / full + Meta-Learner):

```bash
python demo.py up --infra-only
python -m experiments.runner --config all --duration-s 180
```

The runner prints a utility score per configuration (SLA violations, average workers,
oscillation) and saves each run under `data/experiments/`.

## Things we learned by running it for real

These only show up on real infrastructure, not in a simulator:

- **Scaling up crashed the whole job.** A windowed aggregation keeps state on the worker's local disk. When scaling replaced a container, the next batch couldn't find that state and the entire Spark application died, including the unrelated HDFS writer. The streaming job is now stateless.
- **More workers didn't help.** The auto-created Kafka topic had one partition, so only one task could read it. `kafka-init` now creates 6.
- **A restart silently processed nothing.** The Parquet sink's `_spark_metadata` log remembers batch IDs, so after a checkpoint reset every new batch was skipped as "already committed". Output and checkpoints are now reset together.
- **Spark reported zero input rows.** With a Python UDF in the plan, `numInputRows` comes back as 0. Rows are counted from Kafka offset ranges instead.
- **The LLM never scaled down.** Its prompt only mentioned lag, so it kept paying for idle workers. The prompt now states both goals: lag and cost.
- **Warm-up batches poisoned the LLM's capacity estimate.** After a worker restart the first batches are slow, which made capacity look tiny, and the LLM scaled up under almost no load. Implausible samples are now ignored.
- **The throttle flapped.** With 3 workers the normal batch rhythm already produced lag close to the 5,000 trigger. The SLA and trigger moved to 7,000.

## Project layout

```
demo.py              one-command launcher (up / down / status / restart-spark)
docker-compose.yml   Kafka + ZooKeeper, Spark master + workers, Redis, HDFS
load-generator/      event producer with a control API (/scenario, /throttle, /status)
spark-job/           Structured Streaming job: hot path to Redis, archive to HDFS
metrics-exporter/    collects lag, throughput, workers and batch times into one snapshot
agents/              kernel, Fast Controller, Reasoner, Meta-Learner, Verifier, event stream
control_room/        FastAPI server-sent-events backend + single-page dashboard
experiments/         configuration comparison runner and utility score
tests/               unit tests for controller rules, Verifier, Reasoner parsing, kernel loop
```

## Tests

```bash
python -m pytest
```

46 unit tests cover the controller rules, every Verifier invariant, LLM reply parsing,
capacity learning and the budget cap, and the kernel's decision flow, including a slow LLM
not blocking the reflex (with in-memory fakes, no Docker needed).
They run on every push through GitHub Actions.

## Credits

The three-layer architecture (fast controller, LLM reasoner with verifier, meta-learner) is
adapted from the POLARIS paper (SEAMS 2026), which evaluated it on a simulator. This
project applies it to real distributed infrastructure.
