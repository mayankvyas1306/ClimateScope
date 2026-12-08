#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
exec "$PYSPARK_PYTHON" -m src.hdfs_utils demo