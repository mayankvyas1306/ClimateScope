import shutil

import requests
import pytest
from streamlit.testing.v1 import AppTest

import config as cfg
from src import ui
from src.dashboard_utils import load_months, read_current, report, select

pytestmark = pytest.mark.live


def clicked(app, label):
    return next(widget for widget in app.button if widget.label == label).click().run(timeout=120)


def test_server_navigation_filters_and_chart_downloads():
    url = f"http://127.0.0.1:{cfg.PORT}/_stcore/health"
    assert requests.get(url, timeout=8).text.strip() == "ok"
    app = AppTest.from_file("app.py").run(timeout=60)
    assert not app.exception
    assert app.title[0].value == "ClimateScope"
    assert len(app.metric) == 6
    assert len(app.get("plotly_chart")) == 4
    assert app.metric[-1].value == "10,960"

    app.sidebar.multiselect[0].set_value(["Mumbai"]).run(timeout=60)
    app.sidebar.multiselect[1].set_value([2020]).run(timeout=60)
    app.sidebar.multiselect[2].set_value(["Monsoon"]).run(timeout=60)
    assert app.metric[-1].value == "122"
    assert app.metric[1].label == "Total rainfall"
    app.switch_page("src/views/weather_analytics.py").run(timeout=60)
    assert not app.exception
    assert app.sidebar.multiselect[0].value == ["Mumbai"]
    assert app.sidebar.multiselect[1].value == [2020]
    assert app.sidebar.multiselect[2].value == ["Monsoon"]
    assert len(app.tabs) == 6
    assert len(app.get("plotly_chart")) == 9
    assert len(app.get("download_button")) == 6
    assert len(app.dataframe) == 6
    source = load_months(read_current() / "monthly_aggregates.csv")
    expected = report(select(source, ["Mumbai"], [2020], ["Monsoon"]), "rainfall_analysis")
    assert app.dataframe[2].value["Total rainfall (mm)"].tolist() == expected.rainfall_total.tolist()
    app.selectbox[0].set_value("rainfall_total")
    app.selectbox[1].set_value("daily_max_avg")
    app.run(timeout=60)
    assert not app.exception
    app.sidebar.multiselect[0].set_value([]).run(timeout=60)
    assert "No records match" in app.info[0].value
    app = clicked(app, "Reset filters")
    assert len(app.sidebar.multiselect[0].value) == 5
    assert not app.warning


def test_hdfs_and_validation_controls():
    ui.cluster.clear()
    app = AppTest.from_file("app.py").run(timeout=60)
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=60)
    assert not app.exception
    assert app.metric[0].value == "Connected"
    app = clicked(app, "Check HDFS connectivity")
    assert app.metric[1].value == "1"
    app = clicked(app, "Refresh HDFS information")
    assert any("weather_data.csv" in item.value for item in app.code)
    app = clicked(app, "Upload local dataset")
    assert "10,960" in app.success[0].value
    app = clicked(app, "Preview HDFS dataset")
    assert len(app.dataframe[0].value) == 12
    app = clicked(app, "Prepare HDFS download")
    assert "Save weather_data.csv" in app.get("download_button")[0].proto.label
    app = clicked(app, "View latest pipeline execution")
    assert "10,960" in app.success[-1].value
    app.switch_page("src/views/data_quality.py").run(timeout=60)
    assert len(app.get("plotly_chart")) == 3
    assert app.metric[0].value == "10,960"
    assert len(app.dataframe[1].value) == 12
    app = clicked(app, "Run independent validation")
    assert not app.exception and not app.error
    assert "checks passed" in app.success[0].value
    assert len(app.get("download_button")) == 2


def test_unavailable_hdfs_missing_exports_and_failed_attempt(monkeypatch, tmp_path):
    from src import spark_pipeline
    original = read_current()
    workspace = tmp_path / "pipeline-output"
    active = workspace / "runs" / original.name
    shutil.copytree(original, active)
    shutil.copy(cfg.OUTPUT / "current.json", workspace / "current.json")
    monkeypatch.setattr(cfg, "OUTPUT", workspace)
    monkeypatch.setenv("CLIMATESCOPE_HDFS_URI", "file:///")
    monkeypatch.setattr(cfg, "HDFS_URI", "file:///")
    ui.cluster.clear()
    app = AppTest.from_file("app.py").run(timeout=60)
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=60)
    assert "Disconnected" in app.error[0].value
    assert next(widget for widget in app.button if widget.label == "Run PySpark pipeline").disabled
    assert next(widget for widget in app.button if widget.label == "Upload local dataset").disabled

    with pytest.raises(RuntimeError, match="genuine hdfs"):
        spark_pipeline.run()
    assert read_current() == active
    app.switch_page("src/views/overview.py").run(timeout=60)
    assert "previous successful" in app.warning[0].value
    assert app.metric[-1].value == "10,960"

    monkeypatch.setattr(cfg, "OUTPUT", tmp_path / "missing")
    app.run(timeout=60)
    assert "results are unavailable" in app.warning[0].value
    ui.cluster.clear()