import pytest

from src.dashboard_utils import expected_days, kpis, report, select
from src.insights import observations


def test_weighted_temperature_and_combined_filters(months):
    active = select(months, ["Bengaluru"], [2020, 2021], ["Winter", "Monsoon"])
    values = kpis(active)
    assert values["temperature_avg"] == pytest.approx(114 / 5)
    assert values["humidity_avg"] == 67
    assert values["rainfall_total"] == pytest.approx(16.5)
    assert values["rainy_days"] == 3
    assert values["rainy_pct"] == 60
    assert values["record_count"] == 5
    report_row = report(active, "city_comparison", [2020, 2021], ["Winter", "Monsoon"]).iloc[0]
    assert expected_days([2020, 2021], ["Winter", "Monsoon"]) == 363
    assert report_row.coverage_pct == pytest.approx(500 / 363)


def test_year_gaps_and_insights(months):
    active = select(months, ["Bengaluru", "Mumbai"], [2020, 2023], ["Winter", "Monsoon", "Summer / Pre-monsoon"])
    years = report(active, "yearly_trends")
    assert years.temperature_avg_yoy.isna().all()
    statements = observations(active)
    assert "Mumbai" in statements["city_comparison"][0]
    assert "50.00 mm" in statements["rainfall_analysis"][0]
    assert "consecutive" in statements["yearly_trends"][0]
    assert observations(select(months, [], [2020], ["Winter"])) == {}