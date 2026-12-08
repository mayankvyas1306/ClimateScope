#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
for daemon in datanode namenode; do
  if hdfs --daemon status "$daemon" >/dev/null 2>&1; then hdfs --daemon stop "$daemon"; fi
done