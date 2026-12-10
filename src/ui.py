import logging
import os
import subprocess
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import streamlit as st

import config as cfg
from src import hdfs_utils
from src.dashboard_utils import LABELS, kpis, load_months, read_current, report, select
from src.storage import read_json
from src.profiles import hourly_profile

TITLES = {
    "monthly_temperature": "Temperature Analysis", "seasonal_weather": "Seasonal Analysis",
    "rainfall_analysis": "Rainfall Analysis", "humidity_analysis": "Humidity Analysis",
    "city_comparison": "City Comparison", "yearly_trends": "Yearly Trends",
}
CITY_COLORS = dict(zip(cfg.CITIES, ["#096BB6", "#008477", "#A4581D", "#7959A5", "#BB4771"]))
PLOT_CONFIG = {"displaylogo": False, "scrollZoom": True,
               "toImageButtonOptions": {"format": "png", "scale": 2}}
LOG = logging.getLogger("climatescope.dashboard")


def log_failure():
    if not LOG.handlers:
        cfg.LOGS.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(cfg.LOGS / "dashboard.log", encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        LOG.addHandler(handler)
    LOG.exception("Dashboard operation failed")


def fail(exc):
    log_failure()
    st.error(str(exc)[:600] or "The operation failed. See logs/dashboard.log for details.")


def local_time(iso):
    return datetime.fromisoformat(iso).astimezone(ZoneInfo(cfg.TIMEZONE)).strftime("%d %b %Y, %H:%M IST")


@st.cache_data(show_spinner=False)
def result_data(run):
    return load_months(run / "monthly_aggregates.csv"), read_json(run / "pipeline_metadata.json")


def format_size(size):
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    value = float(size)
    for unit in units[:-1]:
        if value < 1024:
            return f"{value:,.1f} {unit}"
        value /= 1024
    return f"{value:,.1f} {units[-1]}"


def data():
    try:
        run = read_current(hourly_profile())
        months, metadata = result_data(run)
        return run, months, metadata
    except FileNotFoundError:
        st.warning("Weather results are unavailable. Run the pipeline from HDFS Explorer or use scripts/start.sh.")
    except Exception as exc:
        fail(exc)
    st.stop()


def last_attempt():
    try:
        return read_json(hourly_profile().output / "last_attempt.json")
    except FileNotFoundError:
        return None


@st.cache_data(ttl=35, show_spinner=False)
def cluster():
    try:
        return hdfs_utils.status(), None
    except (RuntimeError, ValueError, OSError) as exc:
        return None, str(exc)[:600]


def filters(months, profile=None):
    options = {
        "Cities": sorted(months.city.unique().tolist()), "Years": sorted(months.year.unique().tolist()),
        "Seasons": [season for season in cfg.SEASONS if season in set(months.season)],
    }

    defaults = dict(options)
    if profile and len(options["Cities"]) > 5:
        preferred = [city for city in cfg.CITIES if city in options["Cities"]]
        defaults["Cities"] = (preferred + [city for city in options["Cities"] if city not in preferred])[:5]
    prefix = f"{profile.key}_" if profile else ""

    def reset():
        for label, values in defaults.items():
            st.session_state[f"{prefix}selection_{label}"] = values
            st.session_state[f"{prefix}widget_{label}"] = values

    def persist(label):
        st.session_state[f"{prefix}selection_{label}"] = st.session_state[f"{prefix}widget_{label}"]

    st.sidebar.header("Weather filters")
    st.sidebar.button("Reset filters", on_click=reset, width="stretch")
    for label, values in options.items():
        key = f"{prefix}widget_{label}"
        current = st.session_state.get(f"{prefix}selection_{label}", defaults[label])
        if label == "Years":
            previous = st.session_state.get(f"{prefix}available_years")
            if previous is not None and previous != values and current == previous:
                st.session_state[key] = values
                current = values
            st.session_state[f"{prefix}available_years"] = values
        valid = [value for value in current if value in values]
        if key not in st.session_state or any(value not in values for value in st.session_state[key]):
            st.session_state[key] = valid
        selected = st.sidebar.multiselect(label, values, key=key, on_change=persist, args=(label,))
        st.session_state[f"{prefix}selection_{label}"] = selected


def active_filters(months, profile=None):
    prefix = f"{profile.key}_" if profile else ""
    chosen = [st.session_state[f"{prefix}selection_{label}"] for label in ("Cities", "Years", "Seasons")]
    filtered = select(months, *chosen)
    if filtered.empty:
        st.info("No records match these filters. Select at least one city, year and season with data.")
        st.stop()
    return filtered, chosen


def display_kpis(filtered):
    values = kpis(filtered)
    single = filtered.city.nunique() == 1
    items = [
        ("Mean temperature", f"{values['temperature_avg']:.1f} °C"),
        ("Total rainfall" if single else "Combined rainfall", f"{values['rainfall_total']:,.1f} mm"),
        ("Mean humidity", f"{values['humidity_avg']:.1f}%"),
        ("Rainy days" if single else "Rainy city-days", f"{values['rainy_days']:,.0f}"),
        ("Peak daily maximum", f"{values['temperature_high']:.1f} °C"),
        ("Valid weather records", f"{values['record_count']:,.0f}"),
    ]
    for offset in (0, 3):
        for column, (label, value) in zip(st.columns(3), items[offset:offset + 3]):
            column.metric(label, value, border=True)


def plot(figure, key):
    figure.update_layout(margin=dict(l=12, r=12, t=52, b=12), height=335,
                         legend_title_text="", dragmode="pan", title_font_size=17)
    st.plotly_chart(figure, width="stretch", config=PLOT_CONFIG, key=key)


def render_charts(name, result, years, seasons, prefix):
    title = TITLES[name]
    color = dict(color="city", color_discrete_map=CITY_COLORS, labels=LABELS | {
        "city": "City", "year_month": "Month", "year": "Year", "season": "Season"})
    key = f"{prefix}_{name}"
    if name == "monthly_temperature":
        melted = result.melt(["city", "year_month"], ["temperature_avg", "temperature_high", "temperature_low"],
                             var_name="Statistic", value_name="Temperature (°C)")
        melted["Statistic"] = melted["Statistic"].map({
            "temperature_avg": "Mean", "temperature_high": "Highest daily max", "temperature_low": "Lowest daily min"})
        plot(px.line(melted.sort_values("year_month"), x="year_month", y="Temperature (°C)",
                     line_dash="Statistic", title="Monthly temperature", **color), key)
    elif name == "seasonal_weather":
        fields = ["temperature_avg", "rainfall_total", "humidity_avg"]
        metric = st.selectbox("Seasonal metric", fields, format_func=LABELS.get, key=key)
        displayed = result.assign(period=result.season + " · " + result.year.astype(str)).sort_values(
            ["year", "season_order"])
        plot(px.bar(displayed, x="period", y=metric, barmode="group", title="Seasonal weather",
                    category_orders={"period": displayed.period.drop_duplicates().tolist()},
                    **(color | {"labels": color["labels"] | {"period": "Season and year"}})), f"{key}_chart")
    elif name == "rainfall_analysis":
        plot(px.bar(result.sort_values("year_month"), x="year_month", y="rainfall_total",
                    title="Monthly rainfall", barmode="group", **color), key)
        if prefix != "overview":
            plot(px.line(result.sort_values("year_month"), x="year_month", y="rainy_pct", markers=True,
                         title="Monthly rainy-day percentage", **color), f"{key}_rainy")
    elif name == "humidity_analysis":
        plot(px.line(result.sort_values("year_month"), x="year_month", y="humidity_avg",
                     hover_data=["humidity_min", "humidity_max", "record_count"],
                     title="Monthly mean daily humidity", **color), key)
    elif name == "city_comparison":
        fields = ["temperature_avg", "daily_max_avg", "humidity_avg", "rainfall_total", "rainy_days", "rainy_pct"]
        metric = st.selectbox("City comparison metric", fields, format_func=LABELS.get, key=key)
        plot(px.bar(result, x="city", y=metric, hover_data=["record_count", "coverage_pct"],
                    title="City comparison", **color), f"{key}_chart")
        if result.coverage_pct.lt(100).any():
            st.caption("City totals reflect available city-days. Coverage differs from the requested date range.")
    else:
        period = "Annual" if set(seasons) == set(cfg.SEASONS) else "Selected-season yearly"
        for field in ("temperature_avg", "rainfall_total", "humidity_avg"):
            figure = px.line(result, x="year", y=field, markers=True, title=f"{period} {LABELS[field].lower()}", **color)
            figure.update_xaxes(tickmode="array", tickvals=years)
            plot(figure, f"{key}_{field}")
        st.caption("Year-over-year differences require consecutive years. These results describe historical weather variations.")
    return title


def show_reports(filtered, choices, insight_map, *, overview=False, profile=None):
    _, years, seasons = choices
    if overview:
        for group in (("monthly_temperature", "rainfall_analysis"), ("seasonal_weather", "city_comparison")):
            for column, name in zip(st.columns(2), group):
                with column:
                    render_charts(name, report(filtered, name, years, seasons, profile=profile), years, seasons, "overview")
        return
    for tab, name in zip(st.tabs(list(TITLES.values())), TITLES):
        with tab:
            result = report(filtered, name, years, seasons, profile=profile)
            render_charts(name, result, years, seasons, "analytics")
            for statement in insight_map[name]:
                st.write(statement)
            st.caption(f"{len(result):,} groups · {result.record_count.sum():,} valid city-days")
            st.dataframe(result.rename(columns=LABELS), hide_index=True, width="stretch")
            st.download_button("Download filtered CSV", result.to_csv(index=False).encode(),
                               f"{name}.csv", "text/csv", key=f"download_{name}")


def operation(module, timeout, *args):
    with st.spinner("Working…"):
        env = dict(os.environ, CLIMATESCOPE_PROFILE="expanded")
        result = subprocess.run([sys.executable, "-m", module, *args], cwd=cfg.ROOT, text=True, env=env,
                                encoding="utf-8", errors="replace", capture_output=True, timeout=timeout)
    if result.stdout.strip():
        st.code(result.stdout.strip(), language=None)
    return result


def raw_preview(path):
    frame = pd.read_csv(path, nrows=12)
    st.dataframe(frame, hide_index=True, width="stretch")
