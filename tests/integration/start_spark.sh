#!/usr/bin/env bash
# Spark with Delta Lake as a Spark Connect server on port 15002, for test_spark_delta.py.
# As on Databricks, a table without a format is a Delta table.
set -euo pipefail
docker run -d --name hodor-spark -p 127.0.0.1:15002:15002 apache/spark:4.2.1 bash -c "
  /opt/spark/sbin/start-connect-server.sh \
    --packages io.delta:delta-spark_4.2_2.13:4.5.0 \
    --conf spark.jars.ivy=/tmp/ivy \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    --conf spark.sql.sources.default=delta \
    --conf spark.sql.warehouse.dir=/tmp/warehouse &&
  tail -f /opt/spark/logs/*"
