#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
command -v hdfs >/dev/null || { echo "Run bash scripts/setup_hadoop.sh first."; exit 1; }
[[ $(hdfs getconf -confKey fs.defaultFS) == "hdfs://127.0.0.1:9000" ]] || {
  echo "For a separately managed Hadoop installation, start its daemons yourself."; exit 1;
}
[[ -f "$CLIMATE_HOME/hdfs/name/current/VERSION" ]] || { echo "Initialize the new project NameNode after explicit approval."; exit 1; }
mkdir -p "$HADOOP_PID_DIR" "$HADOOP_LOG_DIR"
exec 8>"$CLIMATE_HOME/setup.lock"
flock 8
for daemon in namenode datanode; do
  if ! hdfs --daemon status "$daemon" 8>&- | grep -q "is running"; then hdfs --daemon start "$daemon" 8>&-; fi
done
for ((i=0; i<38; i++)); do
  if report=$(timeout 8 hdfs dfsadmin -report 2>&1) && [[ "$report" =~ Live\ datanodes\ \([1-9][0-9]*\) ]] &&
     [[ $(timeout 8 hdfs dfsadmin -safemode get 2>&1) == *"Safe mode is OFF"* ]]; then
    echo "HDFS ready at $(hdfs getconf -confKey fs.defaultFS)."
    exit 0
  fi
  sleep 1
done
printf '%s\nHDFS unavailable. See %s\n' "$report" "$HADOOP_LOG_DIR"
exit 1