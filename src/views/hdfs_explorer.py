import streamlit as st

from src.hourly_explorer import render
from src.profiles import hourly_profile
from src.ui import cluster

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

render(hourly_profile(), status)
