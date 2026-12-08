import streamlit as st

from src.insights import observations
from src.ui import active_filters, cluster, data, display_kpis, last_attempt, local_time, show_reports

st.title("ClimateScope")
st.markdown("Weather and Climate Data Analytics using Hadoop HDFS and Apache PySpark")
st.caption("Explore historical daily temperatures, rainfall and humidity across five Indian cities.")
run, months, metadata = data()
filtered, choices = active_filters(months)
start, end = filtered.date_min.min().date(), filtered.date_max.max().date()
provenance = metadata["source_dataset"]
st.markdown(f"**Dataset** · {provenance['source']} · {provenance.get('model', 'Declared model')} · {provenance['type']}")
st.caption(f"{filtered.city.nunique()} cities · {start:%d %b %Y} to {end:%d %b %Y} · "
           f"Available years {months.year.min()}–{months.year.max()} · {metadata['clean_count']:,} cleaned records in the full run")

with st.container(border=True):
    left, right = st.columns(2)
    with left:
        status, error = cluster()
        if error:
            st.markdown("**HDFS disconnected**")
            st.caption("Open HDFS Explorer for connection details.")
        else:
            st.markdown("**HDFS connected**")
            st.caption(f"{status['address']} · {status['live_nodes']} active DataNode(s)")
    with right:
        st.markdown("**Last successful Spark run**")
        st.caption(f"{local_time(metadata['processed_at'])} · Spark {metadata['spark_version']}")
attempt = last_attempt()
if attempt and attempt["status"] == "failed":
    st.warning("The latest pipeline attempt failed. Showing the previous successful run.")
display_kpis(filtered)
show_reports(filtered, choices, {}, overview=True)
st.subheader("Selected-period insights")
findings = observations(filtered)
for name in ("monthly_temperature", "rainfall_analysis", "seasonal_weather", "city_comparison"):
    st.write(findings[name][0])
st.write(findings["city_comparison"][1])
st.caption("Season boundaries are standardized for comparison. Local monsoon onset and withdrawal vary by city.")