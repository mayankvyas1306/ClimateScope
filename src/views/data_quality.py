import pandas as pd
import plotly.express as px
import streamlit as st

import config as cfg
from src.storage import read_json
from src.ui import data, fail, local_time, operation, plot, raw_preview

st.title("Data Quality and Validation")
st.caption("Inspect input coverage, cleaning decisions and independent mathematical checks.")
run, _, metadata = data()
try:
    quality = read_json(run / "data_quality.json")
except Exception as exc:
    fail(exc)
    st.stop()

for column, (label, key) in zip(st.columns(4), [
    ("Source records", "raw_count"), ("Valid records", "clean_count"),
    ("Exact duplicates removed", "duplicates"), ("Rejected records", "rejected_count"),
]):
    column.metric(label, f"{quality[key]:,}", border=True)
st.caption(f"{quality['conflicting_records']:,} conflicting records across {quality['conflicting_keys']:,} city-dates · "
           f"{quality['invalid_records']:,} input records with invalid values or malformed data · "
           f"{quality['missing_city_dates']:,} missing clean city-dates · {quality['coverage_percent']:.2f}% coverage")
st.caption(f"Raw dates {quality['raw_date_min']} to {quality['raw_date_max']} · "
           f"{quality['raw_missing_city_dates']:,} missing source city-dates · {quality['columns']} input columns")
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
            title="Valid date coverage by city", labels={"city": "City", "coverage_percent": "Coverage (%)"},
            range_y=[0, 105]), "coverage")
st.dataframe(coverage, hide_index=True, width="stretch")
if quality["reasons"]:
    plot(px.bar(x=list(quality["reasons"].values()), y=list(quality["reasons"]), orientation="h",
                title="Rejection reasons", labels={"x": "Records", "y": "Reason"}), "rejections")
    st.caption("A rejected record can have more than one reason.")
with st.expander("Cleaning methodology"):
    st.write("Exact repeated CSV lines are counted once. Distinct lines sharing a valid city and date are quarantined "
             "together. Missing or invalid values, out-of-scope dates or cities, non-finite numbers, negative rainfall, "
             "out-of-range humidity and inconsistent temperatures are rejected and retained with reasons.")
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
        result = operation("src.validate_results", 180)
        if result.returncode and result.stderr:
            st.error(result.stderr[-850:])
    except Exception as exc:
        fail(exc)
try:
    pointer = read_json(cfg.VALIDATION / "current.json")
    identifier = pointer["id"]
    if len(identifier) != 32 or any(char not in "0123456789abcdef" for char in identifier):
        raise ValueError("Invalid validation run identifier.")
    folder = cfg.VALIDATION / "runs" / identifier
    summary = read_json(folder / "validation_summary.json")
    if summary["run_id"] != metadata["run_id"]:
        st.warning("Stale validation. The checks below used an earlier Spark run.")
    status = st.success if summary["status"] == "PASS" else st.error
    status(f"{summary['passed']:,}/{summary['total']:,} checks passed · {local_time(summary['executed_at'])}")
    result_file = folder / "validation_results.csv"
    result = pd.read_csv(result_file)
    if summary["failed"]:
        result = result.sort_values("status", kind="stable")
    st.dataframe(result, hide_index=True, width="stretch", height=300)
    st.download_button("Download validation results", result_file.read_bytes(), "validation_results.csv", "text/csv")
except FileNotFoundError:
    st.info("Independent validation · Not Run")
except Exception as exc:
    fail(exc)