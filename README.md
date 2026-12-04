# Self-Adaptive Agentic Data Pipeline

A real **Kafka → Spark Structured Streaming → Redis + HDFS** pipeline that keeps itself
healthy. A 3-layer multi-agent system watches it live, slows the producer or adds Spark
workers when a traffic burst hits, scales back down when it passes, and runs every action
through a safety Verifier first. A live **Control Room** UI shows every metric and every
decision as it happens, and lets you trigger bursts and inject faults.

![Control Room during a burst](docs/control-room.jpg)

*The Control Room in Reactive mode during a burst: lag crosses the red SLA line, the Fast
Controller throttles the producer to 50% and adds a second worker, and the Verifier blocks
repeat scale-ups during the cooldown.*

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
| **Fast Controller** | every 2 s | Pure rules. Halves the producer rate when Kafka lag passes `lag_critical`, adds a worker when batches overrun, restores full rate once lag clears. |
| **Reasoner** | every ~12 s | An LLM (via OpenRouter, default `anthropic/claude-haiku-5.5`) reads the metrics and its recent decisions, then chooses the worker count, lifts a throttle or holds. It explains every decision in words, and it is the only layer that scales *down* to save cost. |
| **Meta-Learner** | every ~90 s | An LLM reviews the decision history and retunes thresholds such as `lag_critical` and `cooldown_s`, within hard-coded bounds. |
| **Verifier** | every action | Rejects anything outside 1-3 workers, any scale-down while lag is over the limit, scaling during the 20 s cooldown, and invalid throttle values, whoever proposed it. |

Scaling is real: an approved action runs `docker compose up --scale spark-worker=N`, and
the new container registers with the Spark master. Kafka lag is measured as Kafka's end
offset minus the offsets of the last batch Spark *completed*. The Spark job publishes those
itself, since Structured Streaming doesn't commit to a Kafka consumer group.

## Quickstart

Requirements: Docker Desktop (8 GB of memory for containers is enough) and Python 3.11.

```bash
pip install -r requirements.txt
cp .env.example .env          # add your OPENROUTER_API_KEY (https://openrouter.ai/keys)
python demo.py up             # containers, Spark job, agents, Control Room; opens the browser
```

The Control Room is at http://localhost:8000 and the Spark UI at http://localhost:8080.
`python demo.py status` shows what's running and `python demo.py down` stops everything.

Without an API key, everything except the LLM layers still works: the Reactive mode and the
Verifier need no LLM. Total LLM spend is capped by `LLM_BUDGET_USD` (default $15); the
default model costs about $0.07 per hour of running.

## Demo in six steps

1. **Calm start**: steady load (150 events/s), one worker, everything green.
2. **Agents → Off, then Burst**: 900 events/s arrive, one worker manages about 650/s, and lag climbs past the red SLA line.
3. **Agents → Full**: the Fast Controller throttles within seconds, the Reasoner scales to 3 workers with a written reason, and lag drains.
4. **Burst ends**: the Reasoner scales back down so idle workers stop costing money.
5. **Unsafe: 10 workers**: the action goes through the real Verifier and is rejected, with the reason shown.
6. **Kill a worker**: simulated node failure; the worker's tile turns red and the agents see the lost capacity in their next decision.

## Measured on a laptop

| | Agents off | Reactive agents on |
|---|---|---|
| Peak Kafka lag during a 900 events/s burst | 12,937 and climbing (SLA is 5,000) | Throttled to 50% and a 2nd worker added within seconds |
| Outcome | Backlog keeps growing while the burst lasts | Back under the SLA; full producer rate restored automatically |

Capacity at the default calibration: one worker processes about 650 events/s, three about
1,000-1,200 events/s, so a burst genuinely needs scaling. Both are tunable through
`WORK_FACTOR` and `BURST_RATE` in `.env`.

To compare agent configurations on the same scripted burst (none / reactive / full / full + Meta-Learner):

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

37 unit tests cover the controller rules, every Verifier invariant, LLM reply parsing and
the budget cap, and the kernel's decision flow (with in-memory fakes, no Docker needed).
They run on every push through GitHub Actions.

## Credits

The three-layer architecture (fast controller, LLM reasoner with verifier, meta-learner) is
adapted from the POLARIS paper (SEAMS 2026), which evaluated it on a simulator. This
project applies it to real distributed infrastructure.
