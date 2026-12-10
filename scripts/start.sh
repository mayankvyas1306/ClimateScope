#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
bash scripts/start_hadoop.sh
if ! "$PYSPARK_PYTHON" -c 'from src.dashboard_utils import read_current, load_months; from src.profiles import hourly_profile; load_months(read_current(hourly_profile()) / "monthly_aggregates.csv")' 2>/dev/null; then
  "$PYSPARK_PYTHON" -m src.hourly_pipeline "$@"
fi
exec bash scripts/run_app.sh
