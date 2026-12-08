#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
for program in python3 curl tar gzip sha512sum flock ss; do command -v "$program" >/dev/null; done
python3 -c 'import sys; assert sys.version_info[:2] == (3, 12), sys.version'
"$JAVA_HOME/bin/java" -version
mkdir -p "$CLIMATE_HOME"
case "$(realpath "$CLIMATE_HOME")" in /mnt/*) echo "Use native Linux storage for CLIMATE_HOME."; exit 1;; esac
if ! test -x "$PYSPARK_PYTHON"; then python3 -m venv "$CLIMATE_HOME/venv"; fi
"$PYSPARK_PYTHON" -m pip install -r requirements.txt
"$PYSPARK_PYTHON" -m pip check