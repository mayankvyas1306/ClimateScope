#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
bash scripts/start_hadoop.sh
"$PYSPARK_PYTHON" -m src.hourly_pipeline --startup "$@"
exec bash scripts/run_app.sh
