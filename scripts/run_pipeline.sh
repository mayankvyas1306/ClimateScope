#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
"$PYSPARK_PYTHON" -m src.download_data
exec "$PYSPARK_PYTHON" -m src.spark_pipeline