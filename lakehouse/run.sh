#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$(command -v python)}"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
spark-submit \
  --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.xerial:sqlite-jdbc:3.46.1.3 \
  lakehouse/pipeline.py "$@"
