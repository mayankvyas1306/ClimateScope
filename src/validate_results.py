"""Compare the published Spark results with pandas calculations over cleaned city-days."""
import argparse
import logging
import math
from datetime import UTC, datetime

import pandas as pd

import config as cfg
from src import dashboard_utils as dashboard
from src.storage import atomic_file, read_json, write_json
from src.profiles import selected_profile, validation_for

ABS_TOL = 1e-8
REL_TOL = 1e-10
MONTH = ["city", "year", "month"]
CHECKS = {
    "monthly_temperature": (MONTH, ["temperature_avg", "temperature_high", "temperature_low", "temperature_range_avg"]),
    "seasonal_weather": (["city", "year", "season"], ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days"]),
    "rainfall_analysis": (MONTH, ["rainfall_total", "daily_rainfall_avg", "rainfall_max", "rainy_days", "rainy_pct"]),
    "humidity_analysis": (MONTH, ["humidity_avg", "humidity_min", "humidity_max"]),
    "city_comparison": (["city"], ["temperature_avg", "daily_max_avg", "humidity_avg", "rainfall_total", "rainy_days", "rainy_pct"]),
    "yearly_trends": (["city", "year"], ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days",
                                      "temperature_avg_yoy", "rainfall_total_yoy", "humidity_avg_yoy", "rainy_days_yoy"]),
}


def daily_inputs(path):
    daily = pd.read_parquet(path)
    temporal = pd.to_datetime(daily.date)
    day, month, year = temporal.dt.day, temporal.dt.month, temporal.dt.year
    season_by_month = dict(zip(range(1, 13), ["Winter"] * 2 + ["Summer / Pre-monsoon"] * 3 +
                               ["Monsoon"] * 4 + ["Post-monsoon"] * 3))
    return daily.assign(
        expected_year=year, expected_month=month, expected_day=day,
        expected_season=month.map(season_by_month),
        expected_rainy=daily.rainfall.ge(cfg.RAIN_THRESHOLD),
        expected_range=daily.temperature_max - daily.temperature_min,
    )


def expected(daily, keys):
    daily = daily.assign(year=daily.expected_year, month=daily.expected_month, season=daily.expected_season)
    if not keys:
        daily = daily.assign(whole_selection="all")
        keys = ["whole_selection"]
    group = daily.groupby(keys, as_index=False, sort=True)
    results = group.agg(
        record_count=("date", "size"), temperature_avg=("temperature_mean", "mean"),
        temperature_high=("temperature_max", "max"), temperature_low=("temperature_min", "min"),
        daily_max_avg=("temperature_max", "mean"), temperature_range_avg=("expected_range", "mean"),
        rainfall_total=("rainfall", "sum"), daily_rainfall_avg=("rainfall", "mean"),
        rainfall_max=("rainfall", "max"), rainy_days=("expected_rainy", "sum"),
        humidity_avg=("humidity", "mean"), humidity_min=("humidity", "min"), humidity_max=("humidity", "max"),
    )
    results["rainy_pct"] = results.rainy_days.div(results.record_count).mul(100)
    if keys == ["city", "year"]:
        previous = results.assign(year=results.year + 1)
        metrics = ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days"]
        results = results.merge(previous[keys + metrics], how="left", on=keys, suffixes=("", "_previous"))
        for field in metrics:
            results[f"{field}_yoy"] = results[field] - results.pop(f"{field}_previous")
    return results


def compare(results, name, expected_value, actual, exact=False):
    both_missing = pd.isna(expected_value) and pd.isna(actual)
    difference = None
    if both_missing:
        passed = True
    elif pd.isna(expected_value) or pd.isna(actual):
        passed = False
    elif exact:
        passed = expected_value == actual
    else:
        difference = float(actual - expected_value)
        passed = math.isclose(actual, expected_value, abs_tol=ABS_TOL, rel_tol=REL_TOL)
    if exact and not (pd.isna(expected_value) or pd.isna(actual)):
        if not isinstance(expected_value, str):
            difference = float(actual) - float(expected_value)
    results.append({"test": name, "expected": expected_value, "actual": actual,
                    "difference": difference, "status": "PASS" if passed else "FAIL"})


def compare_groups(checks, name, computed, spark, keys, fields):
    key_results = computed[keys].merge(spark[keys], on=keys, how="outer", indicator=True, validate="one_to_one")
    for finding in ("left_only", "right_only"):
        compare(checks, f"{name} {finding} groups", 0, key_results._merge.eq(finding).sum(), True)
    matched = computed[keys + fields].merge(spark[keys + fields], on=keys, suffixes=("_expected", "_actual"))
    for row in matched.to_dict("records"):
        group = "/".join(str(row[key]) for key in keys)
        for field in fields:
            compare(checks, f"{name} {group} {field}", row[f"{field}_expected"], row[f"{field}_actual"],
                    field in {"record_count", "rainy_days", "rainy_days_yoy"})


def validate(profile=None):
    run = dashboard.read_current(profile)
    validation = validation_for(profile)
    metadata = read_json(run / "pipeline_metadata.json")
    quality = read_json(run / "data_quality.json")
    daily = daily_inputs(run / "clean_weather.parquet")
    months = dashboard.load_months(run / "monthly_aggregates.csv")
    checks = []
    for left, right in (("year", "expected_year"), ("month", "expected_month"), ("day", "expected_day"),
                        ("season", "expected_season"), ("is_rainy_day", "expected_rainy")):
        compare(checks, f"Transformation {left} mismatches", 0, daily[left].ne(daily[right]).sum(), True)
    compare(checks, "Temperature ranges with unexpected values", 0,
            daily.temperature_range.sub(daily.expected_range).abs().gt(ABS_TOL).sum(), True)
    compare(checks, "Unique city-date rows", len(daily), len(daily.drop_duplicates(["city", "date"])), True)
    compare(checks, "Cleaning count reconciliation", quality["raw_count"],
            quality["clean_count"] + quality["duplicates"] + quality["rejected_count"], True)
    if profile:
        from src.hourly_validation import check_hourly
        check_hourly(checks, compare, profile, metadata, quality, daily)
    else:
        compare(checks, "Daily cleaned records", quality["clean_count"], len(daily), True)
    for name, (keys, fields) in CHECKS.items():
        spark = pd.read_csv(run / f"{name}.csv")
        compare_groups(checks, name, expected(daily, keys), spark, keys, ["record_count", *fields])
    cities = sorted(daily.city.unique())
    years = sorted(daily.year.unique())
    seasons = list(cfg.SEASONS)
    scenarios = [
        ("all", cities, years, seasons), ("one city", cities[:1], years, seasons),
        ("multiple cities", cities[:2], years, seasons), ("one year", cities, years[:1], seasons),
        ("nonconsecutive years", cities, years[::2], seasons),
        ("one season", cities, years, seasons[2:3]), ("multiple seasons", cities, years, seasons[1:]),
        ("combined", cities[::2], years[1:4], seasons[::2]),
    ]
    for label, active_cities, active_years, active_seasons in scenarios:
        filtered = dashboard.select(months, active_cities, active_years, active_seasons)
        subset = daily[daily.city.isin(active_cities) & daily.expected_year.isin(active_years) &
                       daily.expected_season.isin(active_seasons)]
        compare(checks, f"{label} empty selection", subset.empty, filtered.empty, True)
        if subset.empty or filtered.empty:
            continue
        overall = expected(subset, []).iloc[0]
        actual = dashboard.kpis(filtered)
        for field in ("record_count", "temperature_avg", "rainfall_total", "humidity_avg", "rainy_days", "temperature_high", "rainy_pct"):
            compare(checks, f"{label} KPI {field}", overall[field], actual[field],
                    field in {"record_count", "rainy_days"})
        for name, (keys, fields) in CHECKS.items():
            compare_groups(checks, f"{label} {name}", expected(subset, keys),
                           dashboard.report(filtered, name), keys, ["record_count", *fields])
    results = pd.DataFrame(checks)
    failures = int(results.status.eq("FAIL").sum())
    summary = {"run_id": metadata["run_id"], "executed_at": datetime.now(UTC).isoformat(),
               "total": len(results), "passed": len(results) - failures, "failed": failures,
               "status": "FAIL" if failures else "PASS"}
    # Publish CSV and summary together under a unique identifier before swapping the public pointer.
    from uuid import uuid4
    identifier = uuid4().hex
    folder = validation / "runs" / identifier
    with atomic_file(folder / "validation_results.csv", newline="") as stream:
        results.to_csv(stream, index=False)
    write_json(folder / "validation_summary.json", summary)
    with atomic_file(validation / "validation_results.csv", newline="") as stream:
        results.to_csv(stream, index=False)
    write_json(validation / "validation_summary.json", summary)
    write_json(validation / "current.json", {"id": identifier})
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    cfg.LOGS.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(filename=cfg.LOGS / "validation.log", level=logging.INFO)
    try:
        summary = validate(selected_profile())
    except Exception as exc:
        logging.exception("Validation failed to execute")
        parser.exit(1, f"Validation could not execute: {exc}\n")
    print(f"Validation {summary['status']} | {summary['passed']:,}/{summary['total']:,} matched | run {summary['run_id']}")
    return int(summary["failed"] > 0)


if __name__ == "__main__":
    raise SystemExit(main())