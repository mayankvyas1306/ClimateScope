"""Spark hourly quality checks, quarantine, coverage and city-day aggregation."""
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F

from src.cleaning import FIELD, transform
from src.hourly_download import COLUMNS

HEADER = ",".join(COLUMNS)
CSV_RECORD = f"^{FIELD}(?:,{FIELD}){{{len(COLUMNS) - 1}}}$"
CSV_SCHEMA = ", ".join(f"{name} string" for name in COLUMNS)


def read_hourly(spark, files):
    if not files or any(not uri.startswith("hdfs://") for uri in files):
        raise ValueError("Hourly Spark ingestion requires verified HDFS CSV paths.")
    lines = spark.read.text(files)
    return lines.where(F.col("value") != HEADER).select(
        F.col("value").alias("raw_line"), F.input_file_name().alias("source_file")
    )


def clean_hourly(raw, profile):
    spark = raw.sparkSession
    coords = [(item["name"], float(item["latitude"]), float(item["longitude"])) for item in profile.cities]
    cities = spark.createDataFrame(coords, "city string, expected_lat double, expected_lon double")
    unique_lines = raw.groupBy("raw_line").agg(F.count("*").alias("copies"),
                                               F.min("source_file").alias("source_file"))
    parsed = unique_lines.withColumn("csv", F.from_csv("raw_line", CSV_SCHEMA, {"quote": '"', "escape": '"'}))
    values = parsed.select("raw_line", "source_file", "copies", *(F.trim(F.col(f"csv.{name}")).alias(name) for name in COLUMNS))
    values = values.join(F.broadcast(cities), "city", "left")
    values = values.withColumn("observed_at", F.expr("try_cast(timestamp as timestamp_ntz)"))
    values = values.withColumn("date", F.to_date("observed_at"))
    numeric = COLUMNS[2:]
    values = values.select("*", *(F.expr(f"try_cast({name} as double)").alias(f"num_{name}") for name in numeric))
    missing = {name: F.col(name).isNull() | (F.col(name) == "") for name in COLUMNS}
    good_time = (F.col("timestamp").rlike(r"^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):00$")
                 & F.col("observed_at").isNotNull() & F.col("date").between(profile.start, profile.end))
    invalid = {"timestamp": ~good_time, "city": F.col("expected_lat").isNull()}
    for name in numeric:
        value = F.col(f"num_{name}")
        invalid[name] = value.isNull() | F.isnan(value) | (F.abs(value) == float("inf"))
    invalid["latitude"] |= ~F.col("num_latitude").between(-90, 90) | (
        F.abs(F.col("num_latitude") - F.col("expected_lat")) > 0.000001)
    invalid["longitude"] |= ~F.col("num_longitude").between(-180, 180) | (
        F.abs(F.col("num_longitude") - F.col("expected_lon")) > 0.000001)
    invalid["rainfall"] |= F.col("num_rainfall") < 0
    invalid["humidity"] |= ~F.col("num_humidity").between(0, 100)
    invalid = {name: F.coalesce(~missing[name] & invalid[name], F.lit(False)) for name in COLUMNS}
    rules = [F.when(~F.col("raw_line").rlike(CSV_RECORD), "Malformed CSV")]
    rules += [F.when(missing[name], f"Missing {name}") for name in COLUMNS]
    rules += [F.when(invalid[name], f"Invalid {name}") for name in COLUMNS]
    parsed = values.withColumn("reason", F.concat_ws("; ", *rules))
    parsed = parsed.select("*", *[flag.alias(f"missing_{name}") for name, flag in missing.items()],
                           *[flag.alias(f"invalid_{name}") for name, flag in invalid.items()])
    parsed = parsed.withColumn("valid_key", F.coalesce(good_time & F.col("expected_lat").isNotNull(), F.lit(False)))
    # Count byte-identical lines once and keep their counts, then quarantine distinct candidate rows at a key.
    group = Window.partitionBy("city", "observed_at")
    marked = parsed.withColumn("conflict", F.when(F.col("valid_key"), F.count("*").over(group) > 1).otherwise(False))
    marked = marked.withColumn("reject_reason", F.concat_ws("; ", F.when(F.col("reason") != "", F.col("reason")),
                                                            F.when(F.col("conflict"), "Conflicting city-hour")))

    marked = marked.persist(StorageLevel.DISK_ONLY)
    accepted = marked.where("reject_reason = ''").select(
        "city", F.col("observed_at").alias("timestamp"), "date",
        *(F.col(f"num_{name}").alias(name) for name in numeric), F.year("date").alias("year"))
    rejects = marked.where("reject_reason != ''").select(
        "raw_line", "source_file", "city", "timestamp", "date", F.col("reject_reason").alias("reason"), "conflict")
    totals = marked.agg(
        F.sum("copies").alias("raw_count"), F.sum(F.col("copies") - 1).alias("duplicates"),
        F.count(F.when(F.col("reject_reason") == "", 1)).alias("clean_count"),
        F.count(F.when(F.col("reject_reason") != "", 1)).alias("rejected_count"),
        F.sum(F.when(F.col("reason") != "", F.col("copies")).otherwise(0)).alias("invalid_records"),
        F.count(F.when(F.col("conflict"), 1)).alias("conflicting_records"),
        F.countDistinct(F.when(F.col("conflict"), F.struct("city", "observed_at"))).alias("conflicting_keys"),
        F.min("date").alias("raw_date_min"), F.max("date").alias("raw_date_max"),
        *[F.sum(F.when(F.col(f"missing_{name}"), F.col("copies")).otherwise(0)).alias(f"missing_{name}")
          for name in COLUMNS],
        *[F.sum(F.when(F.col(f"invalid_{name}"), F.col("copies")).otherwise(0)).alias(f"invalid_{name}")
          for name in COLUMNS],
    ).first().asDict()
    for key in ("raw_date_min", "raw_date_max"):
        totals[key] = str(totals[key]) if totals[key] else None
    quality = {key: value or 0 for key, value in totals.items() if not key.startswith(("missing_", "invalid_"))}
    quality.update(raw_date_min=totals["raw_date_min"], raw_date_max=totals["raw_date_max"],
                   invalid_records=totals["invalid_records"] or 0)
    quality["column_count"] = len(COLUMNS)
    for kind in ("missing", "invalid"):
        quality[f"{kind}_by_column"] = {name: totals[f"{kind}_{name}"] or 0 for name in COLUMNS}
    quality["reasons"] = {row.reason: row["count"] for row in rejects.select(
        F.explode(F.split("reason", "; ")).alias("reason")).groupBy("reason").count().collect()}
    quality["raw_by_city"] = {row.city: row["raw"] for row in marked.where(F.col("expected_lat").isNotNull())
                              .groupBy("city").agg(F.sum("copies").alias("raw")).collect()}
    if quality["raw_count"] != quality["clean_count"] + quality["duplicates"] + quality["rejected_count"]:
        raise RuntimeError("Hourly rejection accounting does not reconcile.")
    return accepted, rejects, quality, marked


def daily_from_hourly(hourly, profile):
    aggregates = hourly.groupBy("city", "date").agg(
        F.count("*").alias("hours_observed"), F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"), F.avg("temperature").alias("temperature_mean"),
        F.max("temperature").alias("temperature_max"), F.min("temperature").alias("temperature_min"),
        F.sum("rainfall").alias("rainfall"), F.avg("humidity").alias("humidity"))
    spark = hourly.sparkSession
    scope = spark.createDataFrame([(row["name"],) for row in profile.cities], "city string").select(
        "city", F.explode(F.sequence(F.lit(profile.start), F.lit(profile.end))).alias("date"))
    coverage = scope.join(aggregates.select("city", "date", "hours_observed"), ["city", "date"], "left").fillna(
        0, subset=["hours_observed"]).withColumn(
        "day_status", F.when(F.col("hours_observed") == 24, "complete")
        .when(F.col("hours_observed") == 0, "missing").otherwise("incomplete"))
    complete = transform(aggregates.where("hours_observed = 24"))
    return complete, coverage


def coverage_summary(coverage, quality, profile):
    days = (profile.end - profile.start).days + 1
    counts = coverage.groupBy("city").agg(
        F.sum("hours_observed").alias("valid"),
        F.count(F.when(F.col("day_status") == "complete", 1)).alias("daily"),
        F.count(F.when(F.col("day_status") == "incomplete", 1)).alias("incomplete"),
        F.count(F.when(F.col("day_status") == "missing", 1)).alias("missing_days"),
    ).orderBy("city").collect()
    raw = quality.pop("raw_by_city")
    cities = [{**row.asDict(), "raw": raw.get(row.city, 0), "expected": days * 24,
               "missing": days * 24 - row.valid, "coverage_percent": 100 * row.valid / (days * 24),
               "daily_coverage_percent": 100 * row.daily / days} for row in counts]
    daily_count = sum(city["daily"] for city in cities)
    if sum(city["valid"] for city in cities) != quality["clean_count"]:
        raise RuntimeError("Hourly coverage does not reconcile with the cleaned record count.")
    return {**quality, "cities": cities, "expected_hours": profile.expected_days * 24,
            "expected_days": profile.expected_days, "daily_count": daily_count,
            "incomplete_days": sum(city["incomplete"] for city in cities),
            "missing_days": sum(city["missing_days"] for city in cities),
            "hourly_coverage_percent": 100 * quality["clean_count"] / (profile.expected_days * 24),
            "daily_coverage_percent": 100 * daily_count / profile.expected_days}
