from pyspark.sql import functions as F
from pyspark.sql.window import Window

MONTH = ["city", "year", "month", "year_month", "season", "season_order"]
SEASON = ["city", "year", "season", "season_order"]
YEAR = ["city", "year"]
SUMS = {
    "record_count": None, "temperature_sum": "temperature_mean",
    "temperature_max_sum": "temperature_max", "humidity_sum": "humidity",
    "rainfall_total": "rainfall", "rainy_days": "is_rainy_day",
    "temperature_range_sum": "temperature_range",
}
EXTREMA = {
    "temperature_high": ("max", "temperature_max"), "temperature_low": ("min", "temperature_min"),
    "rainfall_max": ("max", "rainfall"), "humidity_min": ("min", "humidity"),
    "humidity_max": ("max", "humidity"),
}
DERIVED = {
    "temperature_avg": "temperature_sum", "daily_max_avg": "temperature_max_sum",
    "humidity_avg": "humidity_sum", "daily_rainfall_avg": "rainfall_total",
    "temperature_range_avg": "temperature_range_sum", "rainy_pct": "rainy_days",
}
METRICS = {
    "monthly_temperature": ["temperature_avg", "temperature_high", "temperature_low", "temperature_range_avg"],
    "seasonal_weather": ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days"],
    "rainfall_analysis": ["rainfall_total", "daily_rainfall_avg", "rainfall_max", "rainy_days", "rainy_pct"],
    "humidity_analysis": ["humidity_avg", "humidity_min", "humidity_max"],
    "city_comparison": ["temperature_avg", "daily_max_avg", "humidity_avg", "rainfall_total", "rainy_days", "rainy_pct"],
    "yearly_trends": ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days"],
}
GROUPS = dict(zip(METRICS, [MONTH, SEASON, MONTH, MONTH, ["city"], YEAR]))
YOY = ["temperature_avg", "rainfall_total", "humidity_avg", "rainy_days"]


def monthly(cleaned):
    return cleaned.groupBy(*MONTH).agg(
        F.count("*").alias("record_count"),
        *[F.sum(F.col(source).cast("long") if name == "rainy_days" else F.col(source)).alias(name)
          for name, source in SUMS.items() if source],
        *[getattr(F, operation)(source).alias(name) for name, (operation, source) in EXTREMA.items()],
        F.min("date").alias("date_min"), F.max("date").alias("date_max"),
    )


def summarize(frame, keys):
    return frame.groupBy(*keys).agg(
        *[F.sum(name).alias(name) for name in SUMS],
        *[getattr(F, op)(name).alias(name) for name, (op, _) in EXTREMA.items()],
    )


def build(months):
    results = {}
    for name, keys in GROUPS.items():
        result = months if keys == MONTH else summarize(months, keys)
        for field in METRICS[name]:
            if field in DERIVED:
                scale = 100 if field == "rainy_pct" else 1
                result = result.withColumn(field, scale * F.col(DERIVED[field]) / F.col("record_count"))
        columns = [*keys, "record_count", *METRICS[name]]
        if name == "yearly_trends":
            order = Window.partitionBy("city").orderBy("year")
            consecutive = F.col("year") - F.lag("year").over(order) == 1
            for field in YOY:
                result = result.withColumn(f"{field}_yoy", F.when(
                    consecutive, F.col(field) - F.lag(field).over(order)))
                columns.append(f"{field}_yoy")
        results[name] = result.select(*columns).orderBy(*keys)
    return results