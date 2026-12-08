from src.dashboard_utils import add_metrics, combine, report


def observations(frame):
    if frame.empty:
        return {}
    start, end = frame.date_min.min().date(), frame.date_max.max().date()
    period = f"in the selected data ({start} to {end})"
    cities = report(frame, "city_comparison")
    monthly = add_metrics(combine(frame, ["year_month"]), ["humidity_avg"])
    # Year/season identifies an actual season, preserving comparable time periods.
    seasonal = add_metrics(combine(frame, ["year", "season_order", "season"]),
                           ["temperature_avg", "humidity_avg"])
    yearly = report(frame, "yearly_trends")

    def best(table, metric, label, identify, unit, ascending=False):
        row = table.sort_values(metric, ascending=ascending, kind="stable").iloc[0]
        return f"{label} {period} was {identify(row)} at {row[metric]:,.2f} {unit}."

    city = lambda row: row.city
    month = lambda row: row.year_month
    season = lambda row: f"{row.season}, {row.year}"
    changes = []
    for field, label, unit in (("temperature_avg", "mean temperature", "°C"), ("rainfall_total", "total rainfall", "mm")):
        on_year = yearly.dropna(subset=[f"{field}_yoy"])
        if not on_year.empty:
            latest = on_year.sort_values(["year", "city"], ascending=[False, True]).iloc[0]
            changes.append(f"{latest.city} {label} changed by {latest[f'{field}_yoy']:+,.2f} {unit} "
                           f"from {int(latest.year) - 1} to {int(latest.year)}, using the selected seasons.")
    if not changes:
        changes.append("Select consecutive years with valid records for a year-over-year comparison.")
    return {
        "monthly_temperature": [
            best(cities, "temperature_avg", "Highest city mean temperature", city, "°C"),
            best(cities, "temperature_avg", "Lowest city mean temperature", city, "°C", True)],
        "seasonal_weather": [
            best(seasonal, "temperature_avg", "Highest seasonal mean temperature", season, "°C"),
            best(seasonal, "rainfall_total", "Highest seasonal rainfall across selected cities", season, "mm")],
        "rainfall_analysis": [
            best(monthly, "rainfall_total", "Highest monthly rainfall across selected cities", month, "mm")],
        "humidity_analysis": [
            best(monthly, "humidity_avg", "Highest monthly mean humidity", month, "%"),
            best(seasonal, "humidity_avg", "Highest seasonal mean humidity", season, "%")],
        "city_comparison": [
            best(cities, "rainfall_total", "Highest city rainfall", city, "mm"),
            best(cities, "humidity_avg", "Highest city mean humidity", city, "%"),
            best(cities, "rainy_pct", "Highest city rainy-day share", city, "%")],
        "yearly_trends": changes,
    }