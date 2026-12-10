import streamlit as st

from src.dashboard_utils import yearly_coverage
from src.insights import observations
from src.profiles import hourly_profile
from src.storage import read_json
from src.ui import active_filters, cluster, data, display_kpis, last_attempt, local_time, show_reports, format_size

st.title("ClimateScope")
st.markdown("Weather and Climate Data Analytics using Hadoop HDFS and Apache PySpark")
st.caption("Explore historical hourly temperatures, rainfall and humidity across Indian cities.")
run, months, metadata = data()
profile = hourly_profile()
filtered, choices = active_filters(months, profile)
start, end = filtered.date_min.min().date(), filtered.date_max.max().date()
provenance = metadata["source_dataset"]
available_years = sorted(months.year.unique())
year_labels = ", ".join(map(str, available_years))
st.markdown(f"**Dataset** · {provenance['source']} · {provenance.get('model', 'Declared model')} · {provenance['type']}")
st.caption(f"{filtered.city.nunique()} selected cities · {start:%d %b %Y} to {end:%d %b %Y} · "
           f"{months.city.nunique()} cities with daily results")
st.caption(f"Published years {year_labels}")
if not provenance["complete"]:
    percent = 100 * metadata["raw_count"] / provenance["expected_hours"]
    st.info(f"Partial archive · {percent:.1f}% of the configured hourly scope was downloaded for this run.")
counts = [("Source hours", metadata["raw_count"]), ("Valid hours", metadata["clean_count"]),
          ("Daily aggregates", metadata["daily_count"])]
for column, (label, value) in zip(st.columns(3), counts):
    column.metric(label, f"{value:,}", border=True)
with st.expander("Year-by-year data coverage"):
    st.dataframe(yearly_coverage(months, profile, provenance), hide_index=True, width="stretch")
raw, processed = metadata["raw_storage"], metadata["processed_storage"]
st.caption(f"HDFS storage for this run · Raw {format_size(raw['bytes'])} · "
           f"Processed and analytics {format_size(processed['bytes'])} · "
           f"{metadata['input_and_output_blocks']:,} HDFS blocks")
partitions = metadata["spark_partitions"]
st.caption(f"Spark {metadata['spark_master']} · {metadata['duration_seconds']:.1f}s processing · "
           f"{partitions['input']} input and {partitions['shuffle']} shuffle partitions · "
           f"Raw-to-hourly Parquet size ratio {metadata['compression_ratio']:.2f}×")
st.caption("Daily extrema come from the 24 hourly temperatures. Charts use complete city-days.")
benchmarks = []
for path in sorted(run.glob("benchmark-*.json")):
    measurement = read_json(path)
    if measurement["source_sha256"] == metadata["source_sha256"]:
        benchmarks.append({"Spark master": measurement["master"], "Seconds": measurement["seconds"]})
if benchmarks:
    with st.expander("Hourly aggregation and analytics benchmark"):
        st.table(benchmarks)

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
show_reports(filtered, choices, {}, overview=True, profile=profile)
st.subheader("Selected-period insights")
findings = observations(filtered)
for name in ("monthly_temperature", "rainfall_analysis", "seasonal_weather", "city_comparison"):
    st.write(findings[name][0])
st.write(findings["city_comparison"][1])
st.caption("Season boundaries are standardized for comparison. Local monsoon onset and withdrawal vary by city.")
