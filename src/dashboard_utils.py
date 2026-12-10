import calendar
import json
from datetime import date, timedelta

import pandas as pd

import config as cfg
from src.profiles import output_for
from src.analytics import DERIVED, EXTREMA, GROUPS, METRICS, SUMS, YOY

LABELS = {
    "temperature_avg": "Mean temperature (°C)", "temperature_high": "Highest daily maximum (°C)",
    "temperature_low": "Lowest daily minimum (°C)", "temperature_range_avg": "Mean daily range (°C)",
    "rainfall_total": "Total rainfall (mm)", "daily_rainfall_avg": "Mean daily rainfall (mm)",
    "rainfall_max": "Highest daily rainfall (mm)", "rainy_days": "Rainy city-days",
    "rainy_pct": "Rainy days (%)", "humidity_avg": "Mean relative humidity (%)",
    "humidity_min": "Lowest daily mean humidity (%)", "humidity_max": "Highest daily mean humidity (%)",
    "daily_max_avg": "Mean daily maximum (°C)", "record_count": "Valid city-days",
    "expected_days": "Expected city-days", "coverage_pct": "Coverage (%)",
}
MONTH_COLUMNS = {*GROUPS["monthly_temperature"], *SUMS, *EXTREMA, "date_min", "date_max"}


def load_months(path):
    months = pd.read_csv(path, parse_dates=["date_min", "date_max"], dtype={"year_month": str})
    if not MONTH_COLUMNS.issubset(months) or months.empty:
        raise ValueError("The monthly analytical export is missing data or required columns.")
    if (months["record_count"] <= 0).any() or months[list(SUMS) + list(EXTREMA)].isna().any().any():
        raise ValueError("The monthly analytical export contains invalid statistics.")
    if months.duplicated(["city", "year", "month"]).any():
        raise ValueError("The monthly analytical export contains duplicate groups.")
    return months


def select(months, cities, years, seasons):
    return months.loc[months.city.isin(cities) & months.year.isin(years) & months.season.isin(seasons)].copy()


def combine(frame, keys):
    reducers = {**dict.fromkeys(SUMS, "sum"), **{name: op for name, (op, _) in EXTREMA.items()}}
    if keys:
        return frame.groupby(keys, as_index=False, sort=True).agg(reducers)
    return pd.DataFrame([{col: frame[col].agg(op) for col, op in reducers.items()}])


def add_metrics(frame, fields):
    for field in fields:
        if field in DERIVED:
            scale = 100 if field == "rainy_pct" else 1
            frame[field] = scale * frame[DERIVED[field]] / frame["record_count"]
    return frame


def expected_days(years, seasons, start=cfg.START, end=cfg.END):
    total = 0
    for year in years:
        for month in range(1, 13):
            season_index = 0 if month <= 2 else 1 if month <= 5 else 2 if month <= 9 else 3
            if cfg.SEASONS[season_index] in seasons:
                first = max(start, date(year, month, 1))
                last = min(end, date(year, month, calendar.monthrange(year, month)[1]))
                total += max(0, (last - first + timedelta(days=1)).days)
    return total


def report(frame, name, years=(), seasons=(), profile=None):
    keys = GROUPS[name]
    result = add_metrics(combine(frame, keys), METRICS[name])
    output = [*keys, "record_count", *METRICS[name]]
    if name == "yearly_trends":
        by_city = result.groupby("city")
        consecutive = by_city.year.diff().eq(1)
        for field in YOY:
            result[f"{field}_yoy"] = by_city[field].diff().where(consecutive)
            output.append(f"{field}_yoy")
    if name == "city_comparison" and years and seasons:
        result["expected_days"] = expected_days(years, seasons, profile.start, profile.end) if profile else expected_days(years, seasons)
        result["coverage_pct"] = 100 * result.record_count / result.expected_days
        output.extend(["expected_days", "coverage_pct"])
    return result[output]


def kpis(frame):
    overall = add_metrics(combine(frame, []), ["temperature_avg", "humidity_avg", "rainy_pct"]).iloc[0]
    return overall.to_dict()


def yearly_coverage(months, profile, provenance):
    observed = months.groupby("year").agg(cities=("city", "nunique"), days=("record_count", "sum"))
    downloaded = {}
    for batch in provenance["batches"]:
        year = int(batch["start"][:4])
        downloaded[year] = downloaded.get(year, 0) + batch["hours"]
    rows = []
    for year in range(profile.start.year, profile.end.year + 1):
        expected = expected_days([year], cfg.SEASONS, profile.start, profile.end) * len(profile.cities)
        cities, days = observed.loc[year] if year in observed.index else (0, 0)
        rows.append({"Year": year, "Cities in analytics": int(cities), "Downloaded hours": downloaded.get(year, 0),
                     "Expected hours": expected * 24, "Complete city-days": int(days),
                     "City-day coverage (%)": round(100 * days / expected, 2)})
    return pd.DataFrame(rows)


def read_current(profile=None):
    output = output_for(profile)
    pointer = output / "current.json"
    run_id = json.loads(pointer.read_text(encoding="utf-8"))["run_id"]
    if len(run_id) != 32 or any(char not in "0123456789abcdef" for char in run_id):
        raise ValueError("Invalid published run identifier.")
    return output / "runs" / run_id
