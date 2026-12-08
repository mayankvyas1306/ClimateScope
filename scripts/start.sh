#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
bash scripts/start_hadoop.sh
"$PYSPARK_PYTHON" -m src.download_data
if ! "$PYSPARK_PYTHON" -c 'from src.dashboard_utils import read_current, load_months; from src.storage import read_json, sha256; from config import RAW; p = read_current(); load_months(p / "monthly_aggregates.csv"); assert read_json(p / "pipeline_metadata.json")["source_sha256"] == sha256(RAW)' 2>/dev/null; then
  bash scripts/run_pipeline.sh
fi
exec bash scripts/run_app.sh