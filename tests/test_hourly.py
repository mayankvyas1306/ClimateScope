from datetime import date, timedelta

import pandas as pd
import pytest

from src.dashboard_utils import expected_days, read_current, yearly_coverage
from src.hourly_download import Ledger, VARIABLES, download_order, source_fingerprint, validate_hourly
from src.hourly_pipeline import newer_snapshot
from src.hourly_processing import clean_hourly, coverage_summary, daily_from_hourly
from src.hourly_validation import independently_group
from src.profiles import Batch, HourlyProfile, hourly_profile
from src.storage import read_json

DAY = date(2020, 1, 1)
CITY = {"name": "Bengaluru", "latitude": 12.9716, "longitude": 77.5946}


def test_default_scope_paths_and_verified_geo_catalog(monkeypatch):
    for setting in ("CITIES", "START", "END", "CATALOG"):
        monkeypatch.delenv(f"CLIMATESCOPE_HOURLY_{setting}", raising=False)
    profile = hourly_profile()
    assert len(profile.cities) == len({item["geonames_id"] for item in profile.cities}) == 50
    assert sum(batch.hours for batch in profile.batches()) == 4_383_600
    assert profile.expected_days == 182_650
    assert profile.hdfs_base.startswith("/climatescope")
    assert "hourly/" in profile.hdfs_base
    assert all(batch.path.parts[0].startswith("city=") for batch in profile.batches())
    monkeypatch.setenv("CLIMATESCOPE_HOURLY_CITIES", "Mumbai,Bengaluru")
    monkeypatch.setenv("CLIMATESCOPE_HOURLY_START", "2019-12-31")
    monkeypatch.setenv("CLIMATESCOPE_HOURLY_END", "2020-01-01")
    smaller = hourly_profile()
    assert smaller.key != profile.key
    assert smaller.output != profile.output and smaller.hdfs_base != profile.hdfs_base
    assert sum(batch.hours for batch in smaller.batches()) == 96


def test_hourly_response_shape_and_local_timestamps():
    batch = Batch(CITY, DAY, DAY)
    hours = [f"{DAY}T{i:02d}:00" for i in range(24)]
    payload = {"timezone": "Asia/Kolkata", "utc_offset_seconds": 19800,
               "latitude": 13.0, "longitude": 77.5, "hourly_units": VARIABLES.copy(),
               "hourly": {"time": hours, **{name: [None] * 24 for name in VARIABLES}}}
    assert validate_hourly(payload, batch)["rain"] == [None] * 24
    payload["hourly"]["time"][5] = hours[4]
    with pytest.raises(ValueError, match="timestamps"):
        validate_hourly(payload, batch)
    payload["hourly"]["time"][5] = f"{DAY}T05:00"
    payload["hourly_units"]["rain"] = "inches"
    with pytest.raises(ValueError, match="units"):
        validate_hourly(payload, batch)


def test_quota_persists_across_process_instances(tmp_path, monkeypatch):
    monkeypatch.setattr("src.hourly_download.time.time", lambda: 100000.0)
    ledger_path = tmp_path / "quota.tsv"
    for _ in range(20):
        assert Ledger(ledger_path).reserve(27) == 0
    assert Ledger(ledger_path).reserve(27) == 60
    monkeypatch.setattr("src.hourly_download.time.time", lambda: 100061.0)
    assert Ledger(ledger_path).reserve(27) == 0


def test_download_prioritizes_a_complete_timeline():
    other = {"name": "Mumbai", "latitude": 19.076, "longitude": 72.8777}
    profile = HourlyProfile((CITY, other), date(2019, 1, 1), date(2021, 12, 31))
    ordered = [(batch.city["name"], batch.start.year) for batch in download_order(profile)]
    assert ordered == [
        ("Bengaluru", 2019), ("Bengaluru", 2020), ("Bengaluru", 2021),
        ("Mumbai", 2019), ("Mumbai", 2020), ("Mumbai", 2021),
    ]


def test_startup_republishes_only_a_new_snapshot_that_preserves_coverage():
    old = {"batches": [{"path": "2019.csv", "sha256": "old"}]}
    published = {"source_dataset": old, "source_sha256": source_fingerprint(old)}
    newer = {"batches": [*old["batches"], {"path": "2020.csv", "sha256": "new"}]}
    assert newer_snapshot(published, newer)
    assert not newer_snapshot(published, old)
    assert not newer_snapshot(published, {"batches": newer["batches"][1:]})


def test_coverage_table_labels_unavailable_years_and_leap_years():
    profile = HourlyProfile((CITY,), date(2019, 1, 1), date(2020, 12, 31))
    months = pd.DataFrame({"city": ["Bengaluru"], "year": [2020], "record_count": [31]})
    source = {"batches": [{"start": "2020-01-01", "hours": 31 * 24}]}
    coverage = yearly_coverage(months, profile, source).set_index("Year")
    assert coverage.loc[2019, "Cities in analytics"] == 0
    assert coverage.loc[2019, "Downloaded hours"] == 0
    assert coverage.loc[2020, "Downloaded hours"] == 31 * 24
    assert coverage.loc[2020, "Expected hours"] == 366 * 24
    assert coverage.loc[2020, "City-day coverage (%)"] == pytest.approx(8.47)


def test_hourly_cleaning_and_daily_rollup_are_genuine_spark(spark, tmp_path):
    """Clearly labelled synthetic fixture. The first day is complete and the next is partial."""
    def line(day, hour, temperature=20, rainfall=0.25, humidity=65, lat=CITY["latitude"]):
        return f"2020-01-{day:02d}T{hour:02d}:00,Bengaluru,{lat},77.5946,{temperature},{rainfall},{humidity}"

    lines = [line(1, hour, temperature=hour) for hour in range(24)]
    lines += [lines[0], line(2, 0), line(2, 0, temperature=21), line(2, 1),
              line(2, 2, rainfall=-1), line(2, 3, humidity=101), line(2, 4, humidity=""),
              line(2, 5, lat=13), line(2, 6, temperature="NaN"),
              line(2, 7).replace("07:00", "07:30"), "malformed"]
    profile = HourlyProfile((CITY,), DAY, DAY + timedelta(days=2))
    raw = spark.createDataFrame([(item, "test-fixture") for item in lines], "raw_line string, source_file string")
    cleaned, rejects, quality, cached = clean_hourly(raw, profile)
    try:
        daily, coverage = daily_from_hourly(cleaned, profile)
        result = coverage_summary(coverage, quality, profile)
        row = daily.first()
        assert daily.count() == 1 and row.hours_observed == 24
        assert (row.temperature_mean, row.temperature_min, row.temperature_max) == (11.5, 0, 23)
        assert (row.rainfall, row.humidity, row.is_rainy_day) == (6.0, 65, True)
        assert result["raw_count"] == len(lines)
        assert result["duplicates"] == 1 and result["conflicting_keys"] == 1
        assert result["clean_count"] == 25 and result["rejected_count"] == 9
        assert result["daily_count"] == result["incomplete_days"] == result["missing_days"] == 1
        assert result["reasons"]["Conflicting city-hour"] == 2
        assert result["reasons"]["Malformed CSV"] == 1
        # The off-hour timestamp and the malformed row both contain invalid timestamp text.
        assert result["invalid_by_column"]["timestamp"] == 2
        assert rejects.where("reason LIKE '%Invalid rainfall%'").count() == 1

        target = tmp_path / "hours"
        cleaned.coalesce(1).write.parquet(target.as_uri())
        independent, bad = independently_group(target)
        assert bad == 0
        assert independent.observed.tolist() == [24, 1]
        assert independent.iloc[0].rainfall == 6
        assert independent.iloc[0].temperature_mean == 11.5
        assert independent.iloc[0].hour_mask == 2**24 - 1
    finally:
        cached.unpersist()


def test_coverage_denominator_respects_hourly_scope():
    assert expected_days([2016], ["Winter"], date(2016, 1, 1), date(2016, 2, 1)) == 32
    assert expected_days([2016], ["Winter"]) == 0


@pytest.mark.live
def test_published_real_hourly_snapshot():
    import os
    from urllib.parse import urlsplit
    from src.hdfs_utils import command, download, preview
    from src.profiles import validation_for

    if not os.getenv("CLIMATESCOPE_TEST_HOURLY_DATA"):
        pytest.skip("Set CLIMATESCOPE_TEST_HOURLY_DATA to the verified hourly cache root.")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("CLIMATESCOPE_HOURLY_DATA", os.environ["CLIMATESCOPE_TEST_HOURLY_DATA"])
        profile = hourly_profile()
        run = read_current(profile)
        metadata = read_json(run / "pipeline_metadata.json")
        quality = read_json(run / "data_quality.json")
        uploaded = read_json(profile.output.parent / "uploaded.json")
        assert metadata["hdfs_source"].startswith("hdfs://")
        assert metadata["raw_count"] >= 100_000
        assert metadata["daily_count"] == quality["daily_count"] == len(pd.read_parquet(run / "clean_weather.parquet"))
        assert metadata["raw_storage"]["blocks"] >= len(uploaded["files"])
        uri, batch = uploaded["files"][0], uploaded["source"]["batches"][0]
        rows = preview(uri=uri)
        assert rows and rows[0]["city"] == batch["city"]
        _, sha = download(expected=batch["sha256"], uri=uri)
        assert sha == batch["sha256"]
        parts = urlsplit(uri)
        result = command("fsck", "-fs", f"{parts.scheme}://{parts.netloc}",
                         parts.path, "-files", "-blocks", "-locations")
        assert "HEALTHY" in result.stdout
        validation = read_json(validation_for(profile) / "validation_summary.json")
        assert validation["run_id"] == metadata["run_id"] and validation["failed"] == 0


@pytest.mark.live
def test_expanded_dashboard_pages(monkeypatch):
    import os
    from streamlit.testing.v1 import AppTest

    cache = os.getenv("CLIMATESCOPE_TEST_HOURLY_DATA")
    if not cache:
        pytest.skip("Set CLIMATESCOPE_TEST_HOURLY_DATA to the verified hourly cache root.")
    monkeypatch.setenv("CLIMATESCOPE_HOURLY_DATA", cache)
    profile = hourly_profile()
    metadata = read_json(read_current(profile) / "pipeline_metadata.json")
    app = AppTest.from_file("app.py").run(timeout=90)
    assert not app.sidebar.radio
    assert not app.exception
    assert app.metric[0].value == f"{metadata['raw_count']:,}"
    assert app.metric[2].value == f"{metadata['daily_count']:,}"
    assert len(app.sidebar.multiselect[0].value) == min(5, len(app.sidebar.multiselect[0].options))
    app.switch_page("src/views/weather_analytics.py").run(timeout=90)
    assert not app.exception and len(app.tabs) == 6
    assert len(app.get("download_button")) == 6
    app.switch_page("src/views/hdfs_explorer.py").run(timeout=90)
    assert not app.exception
    assert any(button.label == "Inspect HDFS blocks" for button in app.button)
    app.switch_page("src/views/data_quality.py").run(timeout=90)
    assert not app.exception and not app.error
    assert any(metric.label == "Incomplete city-days" for metric in app.metric)
    assert any("checks passed" in message.value for message in app.success)
    assert app.metric[0].label == "Source hours"
    assert not app.sidebar.radio
