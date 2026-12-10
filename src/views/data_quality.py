import pandas as pd
import plotly.express as px
import streamlit as st

from src.storage import read_json
from src.profiles import hourly_profile
from src.ui import data, fail, local_time, operation, plot, raw_preview

st.title("Data Quality and Validation")
st.caption("Inspect input coverage, cleaning decisions and independent mathematical checks.")
run, _, metadata = data()
profile = hourly_profile()
try:
    quality = read_json(run / "data_quality.json")
except Exception as exc:
    fail(exc)
    st.stop()

for column, (label, key) in zip(st.columns(4), [
    ("Source hours", "raw_count"), ("Valid hours", "clean_count"),
    ("Exact duplicates removed", "duplicates"), ("Rejected hours", "rejected_count"),
]):
    column.metric(label, f"{quality[key]:,}", border=True)
for column, label, value in zip(st.columns(4), ("Daily aggregates", "Incomplete city-days", "Missing city-days", "Daily coverage"),
                                (f"{quality['daily_count']:,}", f"{quality['incomplete_days']:,}",
                                 f"{quality['missing_days']:,}", f"{quality['daily_coverage_percent']:.2f}%")):
    column.metric(label, value, border=True)
st.caption(f"{quality['clean_count']:,}/{quality['expected_hours']:,} hours valid "
           f"({quality['hourly_coverage_percent']:.2f}% of the configured scope). "
           f"{quality['conflicting_keys']:,} conflicting city-hours. Only days with 24 valid hours enter analytics.")

left, right = st.columns(2)
with left:
    plot(px.bar(x=["Source", "Valid"], y=[quality["raw_count"], quality["clean_count"]],
                title="Before and after cleaning", labels={"x": "Stage", "y": "Records"}), "before_after")
with right:
    values = pd.DataFrame({"Missing": quality["missing_by_column"], "Invalid": quality["invalid_by_column"]})
    plot(px.bar(values, barmode="group", title="Missing and invalid input values",
                labels={"index": "Field", "value": "Records", "variable": "Finding"}), "missing_values")
coverage = pd.DataFrame(quality["cities"])
plot(px.bar(coverage, x="city", y="coverage_percent", hover_data=["raw", "valid", "expected", "missing"],
            title="Valid hourly coverage by city", labels={"city": "City", "coverage_percent": "Coverage (%)"},
            range_y=[0, 105]), "coverage")
st.dataframe(coverage, hide_index=True, width="stretch")
if quality["reasons"]:
    plot(px.bar(x=list(quality["reasons"].values()), y=list(quality["reasons"]), orientation="h",
                title="Rejection reasons", labels={"x": "Records", "y": "Reason"}), "rejections")
    st.caption("A rejected record can have more than one reason.")
with st.expander("Cleaning methodology"):
    st.write("Identical source lines count once. Different records for the same city and hour are quarantined. "
             "Invalid hours are rejected. Days with 1–23 valid hours are incomplete, and days with zero are missing.")
st.download_button("Download data quality summary", (run / "data_quality.json").read_bytes(),
                   "data_quality.json", "application/json")
st.subheader("Dataset previews")
try:
    for name, file in [("Raw dataset", "raw_preview.csv"), ("Rejected records", "rejected_preview.csv")]:
        if name == "Rejected records" and not quality["rejected_count"]:
            continue
        with st.expander(name):
            raw_preview(run / file)
    with st.expander("Cleaned dataset"):
        import pyarrow.parquet as pq
        batch = next(pq.ParquetFile(run / "clean_weather.parquet").iter_batches(batch_size=12))
        st.dataframe(batch.to_pandas(), hide_index=True, width="stretch")
except Exception as exc:
    fail(exc)

st.subheader("Independent validation")
if st.button("Run independent validation", type="primary"):
    try:
        result = operation("src.validate_results", 600)
        if result.returncode and result.stderr:
            st.error(result.stderr[-850:])
    except Exception as exc:
        fail(exc)
try:
    pointer = read_json(profile.validation / "current.json")
    identifier = pointer["id"]
    if len(identifier) != 32 or any(char not in "0123456789abcdef" for char in identifier):
        raise ValueError("Invalid validation run identifier.")
    folder = profile.validation / "runs" / identifier
    summary = read_json(folder / "validation_summary.json")
    if summary["run_id"] != metadata["run_id"]:
        st.warning("Stale validation. The checks below used an earlier Spark run.")
    status = st.success if summary["status"] == "PASS" else st.error
    status(f"{summary['passed']:,}/{summary['total']:,} checks passed · {local_time(summary['executed_at'])}")
    result_file = folder / "validation_results.csv"
    result = pd.read_csv(result_file, nrows=5000)
    if summary["failed"]:
        failures = []
        displayed = 0
        for chunk in pd.read_csv(result_file, chunksize=25000):
            failed_chunk = chunk.loc[chunk.status.eq("FAIL")].head(5000 - displayed)
            failures.append(failed_chunk)
            displayed += len(failed_chunk)
            if displayed == 5000:
                break
        result = pd.concat(failures, ignore_index=True)
    if summary["total"] > len(result):
        st.caption("The table shows up to 5,000 rows. Download the CSV for the complete check list.")
    st.dataframe(result, hide_index=True, width="stretch", height=300)
    st.download_button("Download validation results", result_file.read_bytes(), "validation_results.csv", "text/csv")
except FileNotFoundError:
    st.info("Independent validation · Not Run")
except Exception as exc:
    fail(exc)