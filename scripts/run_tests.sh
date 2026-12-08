#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p logs
exec "$PYSPARK_PYTHON" -m pytest --junitxml=logs/pytest-results.xml "$@"