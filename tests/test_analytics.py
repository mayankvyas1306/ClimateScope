import pytest

from src.analytics import build, monthly


def test_spark_six_calculations(known):
    frames = build(monthly(known[0]))
    result = {}
    for name, frame in frames.items():
        result[name] = [row.asDict() for row in frame.collect()]
    jan = result["monthly_temperature"][0]
    assert jan["temperature_avg"] == 20
    assert jan["temperature_range_avg"] == pytest.approx(22 / 3)
    assert (jan["temperature_high"], jan["temperature_low"], jan["record_count"]) == (34, 5, 3)
    winter = result["seasonal_weather"][2]
    assert winter["season"] == "Winter"
    assert winter["rainfall_total"] == pytest.approx(12.5)
    assert winter["humidity_avg"] == 60
    rain = result["rainfall_analysis"][0]
    assert rain["rainy_days"] == 2
    assert rain["rainy_pct"] == pytest.approx(200 / 3)
    assert rain["daily_rainfall_avg"] == pytest.approx(12.5 / 3)
    assert rain["rainfall_max"] == 7.51
    humid = result["humidity_analysis"][0]
    assert (humid["humidity_avg"], humid["humidity_min"], humid["humidity_max"]) == (60, 40, 80)
    bengaluru = result["city_comparison"][0]
    assert bengaluru["temperature_avg"] == pytest.approx(170 / 7)
    assert bengaluru["daily_max_avg"] == pytest.approx(199 / 7)
    assert bengaluru["humidity_avg"] == pytest.approx(465 / 7)
    assert bengaluru["rainfall_total"] == pytest.approx(72.5)
    assert bengaluru["rainy_days"] == 5
    years = result["yearly_trends"]
    assert years[0]["temperature_avg"] == 20
    assert years[0]["rainfall_total"] == pytest.approx(62.5)
    assert years[0]["rainy_days"] == 3
    assert years[1]["temperature_avg_yoy"] == 20
    assert years[1]["rainfall_total_yoy"] == pytest.approx(-58.5)
    assert years[2]["temperature_avg_yoy"] is None