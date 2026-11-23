# Self-Adaptive Agentic Data Pipeline

A real Kafka → Spark Structured Streaming → Redis + HDFS pipeline, managed by a
3-layer self-adaptive multi-agent system that watches the pipeline's health and
fixes problems on its own, with no human in the loop:

- **Fast Controller** (sub-second): reacts to metric thresholds, e.g. throttles the producer during a burst.
- **Reasoner + Verifier** (LLM, every ~15s): makes judgment calls such as scaling Spark workers up or back down. A rule-based Verifier rejects any unsafe action, whatever the LLM proposes.
- **Meta-Learner** (periodic): reflects on the decision log and tunes the other layers' thresholds at runtime.

The control architecture follows POLARIS (SEAMS '26), applied to real
containerized infrastructure instead of a simulator.

## Stack

Docker Compose: Kafka + Zookeeper, Spark 3.5.1 (master + scalable workers),
Redis, HDFS. Python agents; LLM via OpenRouter (or Ollama locally). Streamlit dashboard.

```
docker-compose.yml   infrastructure
load-generator/      synthetic event producer (steady / burst / spike) + throttle endpoint
spark-job/           PySpark streaming job: hot path → Redis, cold path → HDFS Parquet
metrics-exporter/    collects Kafka lag, Spark batch metrics, executor count into one snapshot
agents/              Fast Controller, Reasoner, Verifier, Meta-Learner, Knowledge Base
experiments/         4-configuration comparison runner + utility scoring
dashboard/           live metrics + decision timeline
```

## Quickstart

```bash
cp .env.example .env                                   # add OPENROUTER_API_KEY
for f in */requirements.txt; do pip install -r "$f"; done
docker compose up -d --build
MSYS_NO_PATHCONV=1 docker exec namenode hdfs dfs -chmod -R 777 /    # dev only
MSYS_NO_PATHCONV=1 docker exec -d spark-master bash -c \
  "/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
   --conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 \
   --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
   /opt/spark/work-dir/spark-job/streaming_job.py > /opt/spark/work-dir/spark-job/job.log 2>&1"
python -m experiments.runner --config all --pattern burst --duration-s 120
```

Dashboard: `streamlit run dashboard/app.py` → http://localhost:8501. Spark UI: http://localhost:8080.

## Current results

Burst load, 120s per configuration, real infrastructure (no mocks). Utility combines
SLA violations (Kafka lag > 800), executor cost, and oscillation; higher is better.

| Configuration | Utility | Lag SLA violations (of 15 snapshots) | Decisions |
|---|---|---|---|
| none (no adaptation) | 0.8000 | 3 | 0 |
| reactive (Fast Controller) | 0.8333 | 2 | 4 |
| full (+ Reasoner & Verifier) | 0.8333 | 2 | 6 |
| full_meta (+ Meta-Learner) | 0.8333 | 2 | 10 |

Every adaptive configuration beats no adaptation. This burst only needed
throttling, not scaling, so the three adaptive configurations tie: the cost-aware
Reasoner chose not to pay for extra executors. In separate live tests the Reasoner
scaled a real Spark worker up under load and back down once lag cleared, and the
Verifier rejected an injected unsafe action.

These are single short runs. Longer, repeated runs and harsher scenarios are in progress.
