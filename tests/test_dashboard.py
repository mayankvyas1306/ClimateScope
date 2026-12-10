import os
import shutil

import pytest
import requests
from streamlit.testing.v1 import AppTest

import config as cfg
from src import ui
from src.dashboard_utils import load_months, read_current, report, select
from src.profiles import hourly_profile
from src.storage import read_json, write_json

pytestmark = pytest.mark.live


@pytest.fixture
def published_hourly(monkeypatch):
    cache = os.getenv("CLIMATESCOPE_TEST_HOURLY_DATA")
    if cache:
        monkeypatch.setenv("CLIMATESCOPE_HOURLY_DATA", cache)
    profile = hourly_profile()
    try:
        run = read_current(profile)
    except FileNotFoundError:
        pytest.skip("A published hourly snapshot is required for live dashboard tests.")
    yield profile, run
    ui.cluster.clear()


def clicked(app, label):
    return next(widget for widget in app.button if widget.label == label).click().run(timeout=120)


def test_year_filter_follows_new_results_without_overwriting_a_custom_selection(monkeypatch):
    app = AppTest.from_string("""
import os
import pandas as pd
from src.ui import filters

years = list(range(2016, int(os.environ["CLIMATESCOPE_TEST_LAST_YEAR"]) + 1))
months = pd.DataFrame({"city": "Mumbai", "year": years, "season": "Winter"})
filters(months)
""")
    monkeypatch.setenv("CLIMATESCOPE_TEST_LAST_YEAR", "2019")
    app.run()
    assert app.sidebar.multiselect[1].value == list(range(2016, 2020))
    monkeypatch.setenv("CLIMATESCOPE_TEST_LAST_YEAR", "2025")
    app.run()
    assert app.sidebar.multiselect[1].value == list(range(2016, 2026))
    app.sidebar.multiselect[1].set_value([2025]).run()
    monkeypatch.setenv("CLIMATESCOPE_TEST_LAST_YEAR", "2026")
    app.run()
    assert app.sidebar.multiselect[1].value == [2025]
    assert "2026" in app.sidebar.multiselect[1].options


def test_server_navigation_filters_and_chart_downloads(published_hourly, monkeypatch):
    profile, run = published_hourly
    # Even an explicit legacy CLI setting must leave the dashboard on hourly data.
    monkeypatch.setenv("CLIMATESCOPE_PROFILE", "demo")
    url = f"http://127.0.0.1:{cfg.PORT}/_stcore/health"
    assert requests.get(url, timeout=8).text.strip() == "ok"
    app = AppTest.from_file("app.py").run(timeout=90)
    assert not app.exception and not app.sidebar.radio
    assert app.title[0].value == "ClimateScope"
    metadata = read_json(run / "pipeline_metadata.json")
    assert app.metric[0].label == "Source hours"
    assert app.metric[0].value == f"{metadata['raw_count']:,}"
    assert len(app.get("plotly_chart")) == 4

    source = load_months(run / "monthly_aggregates.csv")
    assert app.sidebar.multiselect[1].options == [str(year) for year in sorted(source.year.unique())]
    row = source.sort_values("year", ascending=False).iloc[0]
    city, year, season = row.city, int(row.year), row.season
    app.sidebar.multiselect[0].set_value([city]).run(timeout=90)
    app.sidebar.multiselect[1].set_value([year]).run(timeout=90)
    app.sidebar.multiselect[2].set_value([season]).run(timeout=90)
    filtered = select(source, [city], [year], [season])
    assert app.metric[-1].value == f"{filtered.record_count.sum():,}"
    app.switch_page("src/views/weather_analytics.py").run(timeout=90)
    assert not app.exception
    assert [widget.value for widget in app.sidebar.multiselect] == [[city], [year], [season]]
    assert len(app.tabs) == 6
    assert len(app.get("download_button")) == 6
    expected = report(filtered, "rainfall_analysis", profile=profile)
    assert app.dataframe[2].value["Total rainfall (mm)"].tolist() == expected.rainfall_total.tolist()
    app.sidebar.multiselect[0].set_value([]).run(timeout=90)
    assert any("No records match" in message.value for message in app.info)
    app = clicked(app, "Reset filters")
    assert len(app.sidebar.multiselect[0].value) == min(5, source.city.nunique())


def test_hdfs_and_validation_controls(published_hourly):
    profile, run = published_hourly
    app = AppTest.from_file("app.py").run(timeout=90)
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=90)
    assert not app.exception
    assert app.metric[0].value == "Connected"
    app = clicked(app, "Check HDFS connectivity")
    assert app.metric[1].value == "1"
    app = clicked(app, "Refresh HDFS information")
    assert any(profile.hdfs_base in item.value for item in app.code)
    app = clicked(app, "Preview HDFS dataset")
    assert len(app.dataframe[0].value) == 12
    app = clicked(app, "Prepare HDFS download")
    assert app.get("download_button")[0].proto.label == "Save verified hourly CSV"
    app = clicked(app, "Inspect HDFS blocks")
    assert any("HEALTHY" in item.value for item in app.code)
    app.switch_page("src/views/data_quality.py").run(timeout=90)
    metadata = read_json(run / "pipeline_metadata.json")
    assert not app.exception and not app.error
    assert app.metric[0].value == f"{metadata['raw_count']:,}"
    assert any("checks passed" in message.value for message in app.success)
    assert len(app.get("download_button")) == 2


def test_unavailable_hdfs_missing_exports_and_failed_attempt(published_hourly, monkeypatch, tmp_path):
    _, original = published_hourly
    monkeypatch.setenv("CLIMATESCOPE_HOURLY_DATA", str(tmp_path / "isolated"))
    isolated = hourly_profile()
    active = isolated.output / "runs" / original.name
    shutil.copytree(original, active)
    write_json(isolated.output / "current.json", {"run_id": original.name})
    write_json(isolated.output / "last_attempt.json", {"status": "failed"})
    monkeypatch.setattr(cfg, "HDFS_URI", "file:///")
    ui.cluster.clear()
    app = AppTest.from_file("app.py").run(timeout=90)
    assert any("previous successful" in message.value for message in app.warning)
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=90)
    assert "Disconnected" in app.error[0].value
    assert next(widget for widget in app.button if widget.label == "Run PySpark pipeline").disabled
    assert next(widget for widget in app.button if widget.label == "Upload cached hourly batches").disabled
    assert read_current(isolated) == active

    monkeypatch.setenv("CLIMATESCOPE_HOURLY_DATA", str(tmp_path / "missing"))
    app.switch_page("src/views/overview.py").run(timeout=90)
    assert any("results are unavailable" in message.value for message in app.warning)
