"""Independently recompute hourly rollups from HDFS Parquet in bounded Pandas batches."""
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from src.hdfs_utils import command

KEYS = ["city", "date"]
COLUMNS = ["city", "timestamp", "latitude", "longitude", "temperature", "rainfall", "humidity"]


def independently_group(path):
    batches = []
    invalid_timestamps = 0
    for part in sorted(path.rglob("part-*.parquet")):
        for batch in pq.ParquetFile(part).iter_batches(batch_size=32768, columns=COLUMNS):
            rows = batch.to_pandas()
            time = pd.to_datetime(rows.timestamp)
            invalid_timestamps += int((time.isna() | time.ne(time.dt.floor("h"))).sum())
            rows["date"] = time.dt.normalize()
            rows["hour_mask"] = np.left_shift(1, time.dt.hour.fillna(0).astype("int64"))
            batches.append(rows.groupby(KEYS, as_index=False).agg(
                observed=("timestamp", "size"), temperature_sum=("temperature", "sum"),
                temperature_max=("temperature", "max"), temperature_min=("temperature", "min"),
                rainfall=("rainfall", "sum"), humidity_sum=("humidity", "sum"),
                latitude=("latitude", "first"), longitude=("longitude", "first"), hour_mask=("hour_mask", "sum")))
    if not batches:
        raise ValueError("No cleaned hourly Parquet files are available for validation.")
    groups = pd.concat(batches, ignore_index=True).groupby(KEYS, as_index=False).agg(
        observed=("observed", "sum"), temperature_sum=("temperature_sum", "sum"),
        temperature_max=("temperature_max", "max"), temperature_min=("temperature_min", "min"),
        rainfall=("rainfall", "sum"), humidity_sum=("humidity_sum", "sum"),
        latitude=("latitude", "first"), longitude=("longitude", "first"), hour_mask=("hour_mask", "sum"))
    groups["temperature_mean"] = groups.temperature_sum.div(groups.observed)
    groups["humidity"] = groups.humidity_sum.div(groups.observed)
    return groups, invalid_timestamps


def check_hourly(checks, compare, profile, metadata, quality, daily):
    # Only the compressed Parquet copy is staged locally. Each input batch has at most 32,768 hours.
    with TemporaryDirectory(prefix="climatescope-validation-") as location:
        folder = Path(location)
        command("dfs", "-get", metadata["hdfs_clean_hourly"], str(folder / "hourly"), timeout=300)
        command("dfs", "-get", metadata["hdfs_run"] + "/processed/day_coverage",
                str(folder / "coverage"), timeout=180)
        grouped, bad_timestamps = independently_group(folder / "hourly")
        coverage = pd.read_parquet(folder / "coverage", columns=KEYS + ["hours_observed", "day_status"])
    compare(checks, "Hourly timestamp alignment mismatches", 0, bad_timestamps, True)
    compare(checks, "Hourly observed count", quality["clean_count"], grouped.observed.sum(), True)
    compare(checks, "Coverage days in configured scope", profile.expected_days, len(coverage), True)
    coverage["date"] = pd.to_datetime(coverage.date)
    expected_dates = pd.MultiIndex.from_product(
        [[city["name"] for city in profile.cities], pd.date_range(profile.start, profile.end)], names=KEYS)
    coverage_dates = pd.MultiIndex.from_frame(coverage[KEYS])
    compare(checks, "Missing coverage keys", 0, len(expected_dates.difference(coverage_dates)), True)
    compare(checks, "Unexpected coverage keys", 0, len(coverage_dates.difference(expected_dates)), True)
    coverage = coverage.merge(grouped[KEYS + ["observed"]], on=KEYS, how="outer", validate="one_to_one")
    observed = coverage.observed.fillna(0)
    compare(checks, "City-day hourly count mismatches", 0, coverage.hours_observed.ne(observed).sum(), True)
    expected_state = np.select([observed.eq(24), observed.eq(0)], ["complete", "missing"], default="incomplete")
    compare(checks, "City-day completeness mismatches", 0, coverage.day_status.ne(expected_state).sum(), True)
    complete = grouped[grouped.observed.eq(24)]
    compare(checks, "Complete city-days missing an individual hour", 0,
            complete.hour_mask.ne((1 << 24) - 1).sum(), True)
    compare(checks, "Complete city-day count", quality["daily_count"], len(complete), True)
    compare(checks, "Incomplete city-day count", quality["incomplete_days"], ((observed > 0) & (observed < 24)).sum(), True)
    compare(checks, "Missing city-day count", quality["missing_days"], observed.eq(0).sum(), True)
    fields = ["temperature_mean", "temperature_min", "temperature_max", "rainfall", "humidity", "latitude", "longitude"]
    actual = daily.assign(date=pd.to_datetime(daily.date))
    matched = complete[KEYS + fields].merge(actual[KEYS + fields], on=KEYS, how="outer",
                                           validate="one_to_one", indicator=True, suffixes=("_expected", "_actual"))
    compare(checks, "Missing or unexpected daily output keys", 0, matched._merge.ne("both").sum(), True)
    for field in fields:
        errors = (~np.isclose(matched[f"{field}_expected"], matched[f"{field}_actual"],
                              atol=1e-8, rtol=1e-10)).sum()
        compare(checks, f"Independent hourly-to-daily {field} mismatches", 0, errors, True)
