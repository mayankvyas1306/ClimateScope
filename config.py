import os
from datetime import date
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parent
DATA = Path(os.getenv("CLIMATESCOPE_DATA", str(ROOT / "data")))
RAW = DATA / "raw" / "weather_data.csv"
PROVENANCE = RAW.with_suffix(".json")
OUTPUT = DATA / "output"
VALIDATION = DATA / "validation"
LOGS = ROOT / "logs"
API = "https://archive-api.open-meteo.com/v1/archive"
MODEL = "era5"
TIMEZONE = "Asia/Kolkata"
START, END = date(2020, 1, 1), date(2025, 12, 31)
CITIES = {
    "Bengaluru": (12.9716, 77.5946), "Mysuru": (12.2958, 76.6394),
    "Mumbai": (19.076, 72.8777), "Delhi": (28.6139, 77.209),
    "Chennai": (13.0827, 80.2707),
}
VARIABLES = {
    "temperature_2m_mean": "temperature_mean", "temperature_2m_max": "temperature_max",
    "temperature_2m_min": "temperature_min", "rain_sum": "rainfall",
    "relative_humidity_2m_mean": "humidity",
}
COLUMNS = ("date", "city", "latitude", "longitude", *VARIABLES.values())
SEASONS = ("Winter", "Summer / Pre-monsoon", "Monsoon", "Post-monsoon")
RAIN_THRESHOLD = 2.5
HDFS_BASE = os.getenv("CLIMATESCOPE_HDFS_BASE", "/climatescope").rstrip("/")
base = PurePosixPath(HDFS_BASE)
if not HDFS_BASE.startswith("/") or base == PurePosixPath("/") or ".." in base.parts or ":" in HDFS_BASE:
    raise ValueError("Set CLIMATESCOPE_HDFS_BASE to a dedicated absolute HDFS directory.")
HDFS_RAW = f"{HDFS_BASE}/raw/weather_data.csv"
HDFS_URI = os.getenv("CLIMATESCOPE_HDFS_URI")
SPARK_MASTER = os.getenv("CLIMATESCOPE_SPARK_MASTER", "local[2]")
SPARK_MEMORY = os.getenv("CLIMATESCOPE_SPARK_MEMORY", "2g")
PORT = int(os.getenv("CLIMATESCOPE_PORT", "8501"))
API_TIMEOUT = (10, 90)
API_RETRIES = 4
ANALYTICS = ("monthly_temperature", "seasonal_weather", "rainfall_analysis",
             "humidity_analysis", "city_comparison", "yearly_trends")