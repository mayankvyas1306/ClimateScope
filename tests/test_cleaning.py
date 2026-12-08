import pytest

import config as cfg


def test_cleaning_reconciliation(known):
    valid, rejects, quality = known
    assert quality["raw_count"] == 24
    assert quality["clean_count"] == valid.count() == 9
    assert quality["duplicates"] == 1
    assert quality["rejected_count"] == rejects.count() == 14
    assert quality["conflicting_records"] == 2
    assert quality["conflicting_keys"] == 1
    assert quality["columns"] == 9
    assert quality["missing_by_column"]["temperature_mean"] == 1
    assert quality["missing_by_column"]["rainfall"] == 1
    assert quality["invalid_by_column"]["humidity"] == 1
    assert quality["invalid_by_column"]["rainfall"] == 2
    assert quality["invalid_by_column"]["date"] == 2
    assert quality["invalid_by_column"]["city"] == 1
    assert quality["reasons"]["Inconsistent temperatures"] == 1
    assert quality["reasons"]["Malformed CSV"] == 2
    assert quality["coverage_percent"] == pytest.approx(900 / 10960)


def test_transformations(known):
    cleaned = known[0]
    assert cleaned.schema["date"].dataType.simpleString() == "date"
    assert cleaned.schema["rainfall"].dataType.simpleString() == "double"
    assert {row.season for row in cleaned.select("season").distinct().collect()} == set(cfg.SEASONS)
    days = cleaned.where("city = 'Bengaluru' AND year_month = '2020-01'").orderBy("date").collect()
    assert [r.is_rainy_day for r in days] == [False, True, True]
    assert [r.temperature_range for r in days] == [10, 5, 7]
    assert [r.day for r in days] == [1, 2, 3]
    assert days[0].month_name == "January"