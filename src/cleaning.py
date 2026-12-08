from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

import config as cfg

# The source contract is one CSV record per line, with RFC 4180 escaping.
FIELD = r'(?:[^",\r\n]*|"(?:[^"]|"")*")'
RECORD = f"^{FIELD}(?:,{FIELD}){{{len(cfg.COLUMNS) - 1}}}$"
STRING_SCHEMA = StructType([StructField(name, StringType()) for name in cfg.COLUMNS])


def read_raw(spark, uri):
    if not uri.startswith("hdfs://"):
        raise ValueError("Spark requires a genuine HDFS input URI.")
    source = spark.read.text(uri)
    original = source.rdd.zipWithIndex().map(lambda item: (*item[0], item[1]))
    indexed = spark.createDataFrame(original, "value string, line long").cache()
    try:
        header = indexed.where("line = 0").select("value").first()
        if header is None or header.value.lstrip("\ufeff") != ",".join(cfg.COLUMNS):
            raise ValueError(f"Unexpected HDFS CSV header. Expected {', '.join(cfg.COLUMNS)}.")
        parsed = parse(indexed.where("line > 0")).cache()
        parsed.count()
        return parsed
    finally:
        indexed.unpersist()


def parse(lines):
    return (lines.withColumn("malformed", ~F.col("value").rlike(RECORD))
            .withColumn("parts", F.from_csv("value", STRING_SCHEMA.simpleString(),
                                           {"quote": '"', "escape": '"'}))
            .select(F.col("value").alias("raw_line"), "malformed", "parts.*"))


def inspect_values(raw):
    result = raw
    for name in cfg.COLUMNS:
        expression = F.trim(F.col(name))
        result = result.withColumn(f"raw_{name}", expression)
        if name == "date":
            expression = F.when(expression.rlike(r"^\d{4}-\d{2}-\d{2}$"),
                                F.expr("try_cast(raw_date as date)"))
        elif name != "city":
            expression = F.expr(f"try_cast(raw_{name} as double)")
        result = result.withColumn(name, expression)

    missing, invalid = {}, {}
    for name in cfg.COLUMNS:
        value = F.col(name)
        text = F.col(f"raw_{name}")
        missing[name] = text.isNull() | (text == "")
        if name == "date":
            bad = value.isNull() | ~value.between(cfg.START, cfg.END)
        elif name == "city":
            bad = ~value.isin(*cfg.CITIES)
        else:
            bad = value.isNull() | F.isnan(value) | (F.abs(value) == float("inf"))
            ranges = {"humidity": (0, 100), "latitude": (-90, 90), "longitude": (-180, 180)}
            if name in ranges:
                bad = bad | ~value.between(*ranges[name])
            if name == "rainfall":
                bad = bad | (value < 0)
        invalid[name] = F.coalesce(~missing[name] & bad, F.lit(False))
    temperature_valid = ~(invalid["temperature_mean"] | invalid["temperature_min"] | invalid["temperature_max"])
    order = temperature_valid & ~F.col("temperature_mean").between(F.col("temperature_min"), F.col("temperature_max"))
    flags = [F.when(F.col("malformed"), "Malformed CSV")]
    flags += [F.when(missing[name], f"Missing {name}") for name in cfg.COLUMNS]
    flags += [F.when(invalid[name], f"Invalid {name}") for name in cfg.COLUMNS]
    flags += [F.when(order, "Inconsistent temperatures")]
    return result.withColumn("reason", F.concat_ws("; ", *flags)), missing, invalid


def transform(valid):
    month = F.month("date")
    season_index = (F.when(month <= 2, 1).when(month <= 5, 2)
                    .when(month <= 9, 3).otherwise(4))
    return (valid.withColumn("year", F.year("date")).withColumn("month", month)
            .withColumn("month_name", F.date_format("date", "MMMM"))
            .withColumn("day", F.dayofmonth("date"))
            .withColumn("year_month", F.date_format("date", "yyyy-MM"))
            .withColumn("season_order", season_index)
            .withColumn("season", F.element_at(F.array(*map(F.lit, cfg.SEASONS)), season_index))
            .withColumn("temperature_range", F.col("temperature_max") - F.col("temperature_min"))
            .withColumn("is_rainy_day", F.col("rainfall") >= cfg.RAIN_THRESHOLD))


def clean(raw):
    typed, missing, invalid = inspect_values(raw)
    scope = F.col("city").isin(*cfg.CITIES) & F.col("date").between(cfg.START, cfg.END)
    totals = typed.agg(
        F.count("*").alias("raw_count"),
        F.countDistinct("raw_line").alias("distinct_count"),
        F.count(F.when(F.col("reason") != "", 1)).alias("invalid_records"),
        F.min("date").alias("raw_min"), F.max("date").alias("raw_max"),
        F.collect_set("city").alias("available_cities"),
        F.countDistinct(F.when(scope, F.struct("city", "date"))).alias("raw_scope_days"),
        *[F.count(F.when(flag, 1)).alias(f"missing_{name}") for name, flag in missing.items()],
        *[F.count(F.when(flag, 1)).alias(f"invalid_{name}") for name, flag in invalid.items()],
    ).first().asDict()
    raw_cities = {row.city: row["count"] for row in typed.groupBy("city").count().collect()
                  if row.city}
    unique = typed.dropDuplicates(["raw_line"])
    marked = (unique.withColumn("group_size", F.count("*").over(Window.partitionBy("city", "date")))
              .withColumn("conflict", F.coalesce(scope & (F.col("group_size") > 1), F.lit(False)))
              .withColumn("reason", F.concat_ws("; ", F.when(F.col("reason") != "", F.col("reason")),
                                              F.when(F.col("conflict"), "Conflicting city-date")))).cache()
    try:
        accepted = transform(marked.where("reason = ''").select(*cfg.COLUMNS)).cache()
        rejects = marked.where("reason != ''").select("raw_line", "city", "date", "reason", "conflict").cache()
        rejection_groups = rejects.groupBy("reason", "conflict").count().collect()
        clean_counts = {row.city: row["count"] for row in accepted.groupBy("city").count().collect()}
        valid_count = sum(clean_counts.values())
        rejected_count = sum(row["count"] for row in rejection_groups)
        duplicates = totals["raw_count"] - totals["distinct_count"]
        if totals["raw_count"] != valid_count + rejected_count + duplicates:
            raise RuntimeError("Cleaning record counts failed to reconcile.")
        reason_counts = rejects.select(F.explode(F.split("reason", "; ")).alias("reason")).groupBy("reason").count()
        span = (cfg.END - cfg.START).days + 1
        expected = span * len(cfg.CITIES)
        quality = {
            "raw_count": totals["raw_count"], "columns": len(cfg.COLUMNS),
            "clean_count": valid_count, "duplicates": duplicates, "rejected_count": rejected_count,
            "invalid_records": totals["invalid_records"],
            "conflicting_records": sum(row["count"] for row in rejection_groups if row.conflict),
            "conflicting_keys": rejects.where("conflict").select("city", "date").distinct().count(),
            "raw_date_min": str(totals["raw_min"]) if totals["raw_min"] else None,
            "raw_date_max": str(totals["raw_max"]) if totals["raw_max"] else None,
            "available_cities": sorted(totals["available_cities"]),
            "expected_records": expected, "raw_missing_city_dates": expected - totals["raw_scope_days"],
            "missing_city_dates": expected - valid_count,
            "coverage_percent": 100 * valid_count / expected,
            "missing_by_column": {name: totals[f"missing_{name}"] for name in cfg.COLUMNS},
            "invalid_by_column": {name: totals[f"invalid_{name}"] for name in cfg.COLUMNS},
            "reasons": {row.reason: row["count"] for row in reason_counts.collect()},
            "cities": [{"city": city, "raw": raw_cities.get(city, 0), "valid": clean_counts.get(city, 0),
                        "expected": span, "missing": span - clean_counts.get(city, 0),
                        "coverage_percent": 100 * clean_counts.get(city, 0) / span}
                       for city in cfg.CITIES],
        }
        return accepted, rejects, quality
    finally:
        marked.unpersist()