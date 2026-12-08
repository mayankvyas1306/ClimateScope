#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$CLIMATE_HOME"
case "$(realpath "$CLIMATE_HOME")" in /mnt/*) echo "Use native Linux storage for CLIMATE_HOME."; exit 1;; esac
if [[ "$HADOOP_HOME" != "$CLIMATE_HOME/hadoop-3.4.3" || "$HADOOP_CONF_DIR" != "$HADOOP_HOME/etc/hadoop" ]]; then
  echo "For an existing Hadoop setup, configure the environment and skip this installer."
  exit 1
fi
exec 8>"$CLIMATE_HOME/setup.lock"
flock 8
if [[ ! -e "$HADOOP_HOME" ]]; then
  archive=hadoop-3.4.3.tar.gz
  url="https://dlcdn.apache.org/hadoop/common/hadoop-3.4.3/$archive"
  cd "$CLIMATE_HOME"
  curl -fL --retry 2 --connect-timeout 15 --max-time 600 -o "$archive" "$url"
  curl -fL --retry 2 --connect-timeout 15 --max-time 60 -o "$archive.sha512" "$url.sha512"
  hash=$(grep -oE '[[:xdigit:]]{128}' "$archive.sha512" | head -1)
  printf '%s  %s\n' "$hash" "$archive" | sha512sum -c -
  tar -xzf "$archive"
fi
export CLIMATE_HOME HADOOP_CONF_DIR
python3 "$ROOT/scripts/configure_hadoop.py"
hadoop version