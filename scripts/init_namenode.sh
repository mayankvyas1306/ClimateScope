#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
[[ "${1:-}" == --approve-new ]] || { echo "Explicit approval required. See README.md."; exit 1; }
[[ "$HADOOP_CONF_DIR" == "$CLIMATE_HOME/hadoop-3.4.3/etc/hadoop" ]] || exit 1
exec 8>"$CLIMATE_HOME/setup.lock"
flock 8
for entry in namenode datanode; do
  if [[ "$entry" == namenode ]]; then kind=name; else kind=data; fi
  expected="$CLIMATE_HOME/hdfs/$kind"
  [[ $(hdfs getconf -confKey "dfs.$entry.$kind.dir") == "$(python3 -c 'import sys;from pathlib import Path;print(Path(sys.argv[1]).resolve().as_uri())' "$expected")" ]] || exit 1
  [[ ! -L "$expected" && $(realpath -m "$expected") == "$expected" ]] || exit 1
  if [[ -d "$expected" && -n $(find "$expected" -mindepth 1 -print -quit) ]]; then
    echo "Existing $entry storage found. Initialization refused."
    exit 1
  fi
done
mkdir -p "$HADOOP_LOG_DIR" "$HADOOP_PID_DIR"
hdfs namenode -format -nonInteractive