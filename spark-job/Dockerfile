# Thin layer on top of the official Spark image adding the Python deps the
# streaming job's foreachBatch (Redis hot path) needs on both the driver
# and the executors. See docker-compose.yml.
FROM apache/spark:3.5.1

USER root
RUN pip install --no-cache-dir redis==5.0.4
USER spark
