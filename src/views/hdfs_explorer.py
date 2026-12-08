import pandas as pd
import streamlit as st

import config as cfg
from src import hdfs_utils
from src.spark_pipeline import processing_lock
from src.storage import sha256
from src.ui import cluster, fail, last_attempt, local_time, operation

st.title("HDFS Explorer")
st.caption("Inspect and manage the weather dataset in the ClimateScope HDFS namespace.")
check, refresh = st.columns(2)
if check.button("Check HDFS connectivity", width="stretch"):
    cluster.clear()
if refresh.button("Refresh HDFS information", width="stretch"):
    cluster.clear()
    st.session_state["show_listing"] = True
with st.spinner("Checking the configured NameNode…"):
    status, error = cluster()
if error:
    st.error(f"Disconnected · {error}")
    st.info("Start the project cluster with bash scripts/start_hadoop.sh and refresh.")
else:
    left, middle, right = st.columns(3)
    left.metric("NameNode", "Connected", border=True)
    middle.metric("Active DataNodes", status["live_nodes"] if status["live_nodes"] is not None else "Unavailable", border=True)
    right.metric("Safe mode", "Off" if "Safe mode is OFF" in status["safe_mode"] else "On", border=True)
    st.caption(status["address"])
    with st.expander("HDFS storage report"):
        st.code(status["report"], language=None)
st.code("\n".join([cfg.HDFS_RAW, f"{cfg.HDFS_BASE}/processed/clean_weather",
                   *[f"{cfg.HDFS_BASE}/analytics/{name}" for name in cfg.ANALYTICS]]), language=None)
upload, preview, download = st.columns(3)
if upload.button("Upload local dataset", disabled=status is None, width="stretch"):
    try:
        with st.spinner("Uploading and checking SHA-256…"), processing_lock():
            result = hdfs_utils.upload()
        st.success(f"Uploaded and verified {result['count']:,} records.")
        st.code(f"{result['uri']}\nSHA-256 {result['sha256']}\n{result['output']}", language=None)
        st.session_state["show_listing"] = True
    except Exception as exc:
        fail(exc)
if preview.button("Preview HDFS dataset", disabled=status is None, width="stretch"):
    try:
        with st.spinner("Reading HDFS preview…"):
            st.dataframe(pd.DataFrame(hdfs_utils.preview()), hide_index=True, width="stretch")
    except Exception as exc:
        fail(exc)
if download.button("Prepare HDFS download", disabled=status is None, width="stretch"):
    try:
        with st.spinner("Retrieving HDFS data…"):
            st.session_state["hdfs_download"] = hdfs_utils.download(
                expected=sha256(cfg.RAW) if cfg.RAW.is_file() else None)
        st.success("Retrieved weather_data.csv from HDFS.")
    except Exception as exc:
        st.session_state.pop("hdfs_download", None)
        fail(exc)
if "hdfs_download" in st.session_state:
    payload, checksum = st.session_state["hdfs_download"]
    st.caption(f"Downloaded SHA-256 {checksum}")
    st.download_button("Save weather_data.csv", payload, "weather_data.csv", "text/csv")
if status and st.session_state.get("show_listing"):
    try:
        with st.spinner("Reading project directory information…"), st.expander("Project files", expanded=True):
            for label, output in hdfs_utils.listing().items():
                st.markdown(f"**{label}**")
                st.code(output, language=None)
    except Exception as exc:
        fail(exc)
st.subheader("Spark processing")
if st.button("Run PySpark pipeline", type="primary", disabled=status is None):
    try:
        result = operation("src.spark_pipeline", 600)
        if result.returncode:
            st.error(result.stderr[-850:] or "Processing failed. See logs/pipeline.log.")
        else:
            st.success("Published a new Spark run. Overview and Weather Analytics will use the new results.")
    except Exception as exc:
        fail(exc)
if st.button("View latest pipeline execution"):
    try:
        attempt = last_attempt()
        if attempt is None:
            st.info("The pipeline has not been run.")
        elif attempt["status"] == "failed":
            st.error(attempt["error"])
            st.caption("Any previous successful dashboard run remains available.")
        else:
            st.success(f"{attempt['clean_count']:,} records processed · {local_time(attempt['processed_at'])}")
            st.json(attempt, expanded=False)
    except Exception as exc:
        fail(exc)