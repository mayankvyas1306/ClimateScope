#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
if [[ "${CLIMATESCOPE_PROFILE:-expanded}" == expanded ]]; then
  exec "$PYSPARK_PYTHON" -m src.hourly_pipeline "$@"
fi
"$PYSPARK_PYTHON" -m src.download_data
exec "$PYSPARK_PYTHON" -m src.spark_pipeline "$@"