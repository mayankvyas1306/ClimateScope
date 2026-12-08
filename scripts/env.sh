#!/usr/bin/env bash
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
export CLIMATE_HOME="${CLIMATE_HOME:-$HOME/.local/share/climatescope}"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-$CLIMATE_HOME/hadoop-3.4.3}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export HADOOP_PID_DIR="${HADOOP_PID_DIR:-$CLIMATE_HOME/pids}"
export HADOOP_LOG_DIR="${HADOOP_LOG_DIR:-$CLIMATE_HOME/logs}"
export PATH="$CLIMATE_HOME/venv/bin:$HADOOP_HOME/bin:$PATH"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_PYTHON="$CLIMATE_HOME/venv/bin/python"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"