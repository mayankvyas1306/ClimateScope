#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
exec "$PYSPARK_PYTHON" -m streamlit run app.py --server.headless true --server.address 127.0.0.1 --server.port "${CLIMATESCOPE_PORT:-8501}"