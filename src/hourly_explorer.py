"""Expanded-only HDFS controls, using the same Streamlit explorer page."""
from urllib.parse import urlsplit

import pandas as pd
import streamlit as st

from src import hdfs_utils
from src.dashboard_utils import read_current
from src.storage import read_json
from src.ui import fail, format_size, last_attempt, local_time, operation


def optional_json(path):
    return read_json(path) if path.is_file() else None


def render(profile, status):
    root = profile.hdfs_base
    st.code(f"{root}/raw\n{root}/runs/<run-id>/processed\n{root}/runs/<run-id>/analytics", language=None)
    snapshot = optional_json(profile.output.parent / "cache_manifest.json")
    if snapshot:
        st.caption(f"Verified local cache · {snapshot['record_count']:,}/{snapshot['expected_hours']:,} hours")
    uploaded = optional_json(profile.output.parent / "uploaded.json")
    metadata = None
    try:
        metadata = read_json(read_current(profile) / "pipeline_metadata.json")
    except FileNotFoundError:
        pass
    if metadata:
        pending = (snapshot["record_count"] - metadata["raw_count"]) if snapshot else 0
        if pending > 0:
            st.info(f"The verified cache has {pending:,} more hours. Run the pipeline to publish them.")
        latest = metadata["hdfs_run"]
        paths = ["processed/clean_hourly", "processed/rejected_hours", "processed/day_coverage",
                 "processed/daily_weather"]
        from config import ANALYTICS
        paths.extend(f"analytics/{name}" for name in ANALYTICS)
        st.code("\n".join(f"{latest}/{path}" for path in paths), language=None)
        raw, processed = metadata["raw_storage"], metadata["processed_storage"]
        st.caption(f"Published snapshot · raw {format_size(raw['bytes'])}, {raw['blocks']:,} blocks · "
                   f"processed {format_size(processed['bytes'])}, {processed['blocks']:,} blocks")
    allow = st.checkbox("Allow a partial hourly snapshot", value=bool(metadata and not metadata["source_dataset"]["complete"]),
                        help="Process verified cached batches and show the missing coverage against the configured dates and cities.")
    args = ["--allow-partial"] if allow else []
    controls = st.columns(2)
    if controls[0].button("Upload cached hourly batches", disabled=status is None, width="stretch"):
        execute(*args, "--upload-only", success="Hourly batches uploaded and verified.")
        uploaded = optional_json(profile.output.parent / "uploaded.json")
    if controls[1].button("Run PySpark pipeline", disabled=status is None, width="stretch", type="primary"):
        execute(*args, success="Published a new hourly Spark run.")
        uploaded = optional_json(profile.output.parent / "uploaded.json")
    if st.button("View latest hourly pipeline execution"):
        attempt = last_attempt()
        if attempt is None:
            st.info("The expanded pipeline has not run for this profile.")
        elif attempt["status"] == "failed":
            st.error(attempt["error"])
        else:
            st.success(f"{attempt['raw_count']:,} hourly records processed · {local_time(attempt['processed_at'])}")
            st.json({key: value for key, value in attempt.items() if key != "source_dataset"}, expanded=False)
    if not uploaded:
        st.info("Download ERA5 batches with python -m src.hourly_download, then upload or run the pipeline from this page.")
        return
    raw = uploaded["storage"]
    st.caption(f"Latest upload · {len(uploaded['files']):,} batches · {format_size(raw['bytes'])} · {raw['blocks']:,} HDFS blocks")
    root_uri = uploaded["root"]
    if status and st.session_state.get("show_listing"):
        try:
            with st.expander("HDFS directory and storage information", expanded=True):
                st.code(hdfs_utils.command("dfs", "-ls", root_uri).stdout)
                st.code(hdfs_utils.command("dfs", "-du", "-h", root_uri).stdout)
                st.code(hdfs_utils.command("dfs", "-count", "-h", root_uri).stdout)
        except Exception as exc:
            fail(exc)
    batches = uploaded["source"]["batches"]
    index = st.selectbox("Hourly CSV batch", range(len(batches)),
                         format_func=lambda i: f"{batches[i]['city']} · {batches[i]['start']} to {batches[i]['end']}")
    batch = batches[index]
    uri = uploaded["files"][index]
    st.caption(f"{batch['hours']:,} hourly rows · {format_size(batch['bytes'])}")
    first, second, third = st.columns(3)
    if first.button("Preview HDFS dataset", disabled=status is None):
        try:
            st.dataframe(pd.DataFrame(hdfs_utils.preview(uri=uri)), hide_index=True, width="stretch")
        except Exception as exc:
            fail(exc)
    if second.button("Prepare HDFS download", disabled=status is None):
        try:
            contents, checksum = hdfs_utils.download(expected=batch["sha256"], uri=uri)
            st.caption(f"Downloaded SHA-256 {checksum}")
            st.download_button("Save verified hourly CSV", contents, uri.rsplit("/", 1)[-1], "text/csv")
        except Exception as exc:
            fail(exc)
    if third.button("Inspect HDFS blocks", disabled=status is None):
        try:
            parts = urlsplit(uri)
            result = hdfs_utils.command("fsck", "-fs", f"{parts.scheme}://{parts.netloc}",
                                        parts.path, "-files", "-blocks", "-locations", timeout=30)
            st.code(result.stdout)
        except Exception as exc:
            fail(exc)


def execute(*args, success):
    try:
        result = operation("src.hourly_pipeline", 1800, *args)
        if result.returncode:
            st.error(result.stderr[-850:] or "Hourly processing failed. See logs/hourly-pipeline.log.")
        else:
            st.success(success)
    except Exception as exc:
        fail(exc)
