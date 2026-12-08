import subprocess
import sys
from uuid import uuid4

import pandas as pd
import pytest
import requests
from streamlit.testing.v1 import AppTest

import config as cfg
from src import hdfs_utils
from src.dashboard_utils import load_months, read_current
from src.download_data import request_weather, validate_daily
from src.storage import read_json, sha256

pytestmark = pytest.mark.live


def test_live_api_and_acquired_dataset():
    with requests.Session() as client:
        data = request_weather(client, dict(latitude=12.9716, longitude=77.5946,
                               timezone=cfg.TIMEZONE, models=cfg.MODEL, daily=",".join(cfg.VARIABLES),
                               start_date=str(cfg.START), end_date=str(cfg.START)))
    daily = validate_daily(data, cfg.START, cfg.START)
    assert all(daily[field][0] is not None for field in cfg.VARIABLES)
    source = read_json(cfg.PROVENANCE)
    assert source["record_count"] == 10960
    assert source["scope_city_dates"] == 10960
    assert source["sha256"] == sha256(cfg.RAW)


def test_hdfs_copy_preview_and_download():
    status = hdfs_utils.status()
    assert status["address"].startswith("hdfs://")
    assert status["live_nodes"] == 1
    assert "Safe mode is OFF" in status["safe_mode"]
    assert hdfs_utils.command("getconf", "-confKey", "dfs.replication").stdout.strip() == "1"
    source = hdfs_utils.upload()
    result, checksum = hdfs_utils.download(source["sha256"])
    assert result == cfg.RAW.read_bytes()
    assert checksum == sha256(cfg.RAW)
    assert len(hdfs_utils.preview(5)) == 5
    directory = f"{status['address']}{cfg.HDFS_BASE}/test-{uuid4().hex}"
    target = f"{directory}/weather_data.csv"
    hdfs_utils.command("dfs", "-mkdir", directory)
    try:
        hdfs_utils.command("dfs", "-cp", source["uri"], target)
        assert target.endswith("weather_data.csv")
        assert "weather_data.csv" in hdfs_utils.command("dfs", "-ls", directory).stdout
        assert "weather_data.csv" in hdfs_utils.command("dfs", "-du", directory).stdout
        hdfs_utils.command("dfs", "-count", directory)
        hdfs_utils.command("dfs", "-rm", target)
    finally:
        if hdfs_utils.command("dfs", "-test", "-e", target, check=False).returncode == 0:
            hdfs_utils.command("dfs", "-rm", target)
        hdfs_utils.command("dfs", "-rmdir", directory)


def test_repeat_pipeline_hdfs_and_independent_validation():
    before = read_current()
    app = AppTest.from_file("app.py").run(timeout=60)
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=60)
    run_button = next(widget for widget in app.button if widget.label == "Run PySpark pipeline")
    app = run_button.click().run(timeout=240)
    assert not app.exception and not app.error
    assert "Published a new Spark run" in app.success[0].value
    after = read_current()
    assert before != after
    metadata = read_json(after / "pipeline_metadata.json")
    assert metadata["hdfs_source"].startswith("hdfs://")
    assert metadata["clean_count"] == 10960
    assert len(pd.read_parquet(after / "clean_weather.parquet")) == 10960
    pd.testing.assert_frame_equal(load_months(before / "monthly_aggregates.csv"),
                                  load_months(after / "monthly_aggregates.csv"))
    paths = ["processed/clean_weather", "processed/rejected_records", *(
        f"analytics/{name}" for name in cfg.ANALYTICS)]
    for path in paths:
        listing = hdfs_utils.command("dfs", "-ls", f"{hdfs_utils.address()}{cfg.HDFS_BASE}/{path}").stdout
        assert "_SUCCESS" in listing and ".parquet" in listing
    app.switch_page("src/views/data_quality.py").run(timeout=60)
    assert any("Stale validation" in message.value for message in app.warning)
    status = subprocess.run([sys.executable, "-m", "src.validate_results"], capture_output=True, text=True, timeout=90)
    assert status.returncode == 0, status.stderr
    summary = read_json(cfg.VALIDATION / "validation_summary.json")
    assert summary["failed"] == 0 and summary["run_id"] == metadata["run_id"]