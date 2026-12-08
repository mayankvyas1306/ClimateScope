"""Acquire real Open-Meteo ERA5 daily estimates or import a compatible CSV."""
import argparse
import csv
import math
import shutil
import time
from datetime import UTC, date, datetime, timedelta

import requests

import config as cfg
from src.storage import atomic_file, read_json, sha256, write_json


def dataset_info(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if tuple(next(reader, ())) != cfg.COLUMNS:
            raise ValueError(f"Expected CSV header: {', '.join(cfg.COLUMNS)}")
        count, dates, cities, keys = 0, set(), set(), set()
        for row in reader:
            count += 1
            if len(row) < 2:
                continue
            if row[1] in cfg.CITIES:
                cities.add(row[1])
            try:
                parsed = date.fromisoformat(row[0])
            except ValueError:
                continue
            dates.add(parsed)
            if cfg.START <= parsed <= cfg.END and row[1] in cfg.CITIES:
                keys.add((row[1], parsed))
    if not count:
        raise ValueError("The weather CSV contains no observations.")
    return {
        "record_count": count, "cities": sorted(cities), "sha256": sha256(path),
        "date_min": str(min(dates)) if dates else None, "date_max": str(max(dates)) if dates else None,
        "scope_city_dates": len(keys),
        "expected_city_dates": len(cfg.CITIES) * ((cfg.END - cfg.START).days + 1),
    }


def validate_daily(payload, start, end, hourly=False):
    if not isinstance(payload, dict) or payload.get("error"):
        raise ValueError(f"Invalid API response: {payload}")
    if payload.get("timezone") != cfg.TIMEZONE:
        raise ValueError("Unexpected API timezone.")
    dates = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
    daily = payload.get("daily")
    if not isinstance(daily, dict) or daily.get("time") != dates:
        raise ValueError("API dates do not match the requested daily range.")
    units = payload.get("daily_units", {})
    daily = daily.copy()

    def series(data, name, length, actual_unit, expected_unit):
        items = data.get(name)
        if actual_unit != expected_unit or not isinstance(items, list) or len(items) != length:
            raise ValueError(f"Invalid API units or length for {name}.")
        if any(value is not None and (type(value) not in (int, float) or not math.isfinite(value))
               for value in items):
            raise ValueError(f"Invalid API values for {name}.")
        return items

    for name, unit in zip(cfg.VARIABLES, ("°C", "°C", "°C", "mm", "%")):
        if hourly and name == "relative_humidity_2m_mean":
            readings = payload.get("hourly", {})
            time_keys = [f"{day}T{hour:02d}:00" for day in dates for hour in range(24)]
            if readings.get("time") != time_keys:
                raise ValueError("Hourly humidity dates do not match the expected local hours.")
            values = series(readings, "relative_humidity_2m", len(time_keys),
                            payload.get("hourly_units", {}).get("relative_humidity_2m"), "%")
            blocks = (values[i:i + 24] for i in range(0, len(values), 24))
            daily[name] = [sum(block) / 24 if None not in block else None for block in blocks]
        else:
            series(daily, name, len(dates), units.get(name), unit)
    return daily


def request_weather(session, params):
    for attempt in range(cfg.API_RETRIES):
        delay = 2 ** attempt
        try:
            response = session.get(cfg.API, params=params, timeout=cfg.API_TIMEOUT)
            if response.status_code == 400:
                raise ValueError(f"Open-Meteo rejected the weather query: {response.text[:350]}")
            remaining = response.headers.get("Retry-After", "")
            if remaining.isdigit():
                delay = max(delay, int(remaining))
                if response.status_code == 429 and delay > 120:
                    raise ValueError(f"Open-Meteo rate limit. Retry after {delay} seconds.")
            if 400 <= response.status_code < 500 and response.status_code != 429:
                raise ValueError(f"Open-Meteo returned HTTP {response.status_code}.")
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            if attempt == cfg.API_RETRIES - 1:
                raise RuntimeError(f"Open-Meteo request failed after {cfg.API_RETRIES} attempts: {exc}") from exc
            time.sleep(delay)


def download():
    rows, sources = [], {}
    with requests.Session() as session:
        for city, (lat, lon) in cfg.CITIES.items():
            cache = cfg.RAW.parent / "cache" / f"{city}-{cfg.MODEL}-{cfg.START}-{cfg.END}.json"
            params = dict(latitude=lat, longitude=lon, start_date=str(cfg.START), end_date=str(cfg.END),
                          timezone=cfg.TIMEZONE, models=cfg.MODEL, daily=",".join(cfg.VARIABLES))
            if cache.exists():
                cached = read_json(cache)
                payload, hourly = cached["response"], cached["hourly_humidity"]
                daily = validate_daily(payload, cfg.START, cfg.END, hourly)
            else:
                hourly = False
                try:
                    payload = request_weather(session, params)
                except ValueError as exc:
                    if "relative_humidity_2m_mean" not in str(exc):
                        raise
                    hourly = True
                    params["daily"] = ",".join(list(cfg.VARIABLES)[:-1])
                    params["hourly"] = "relative_humidity_2m"
                    payload = request_weather(session, params)
                daily = validate_daily(payload, cfg.START, cfg.END, hourly)
                write_json(cache, {"response": payload, "hourly_humidity": hourly})
                time.sleep(1)
            for values in zip(daily["time"], *(daily[name] for name in cfg.VARIABLES)):
                rows.append((values[0], city, lat, lon, *values[1:]))
            sources[city] = {
                "requested_coordinates": [lat, lon],
                "model_grid_coordinates": [payload["latitude"], payload["longitude"]],
                "humidity_method": "mean of 24 hourly readings" if hourly else "API daily mean",
            }
    with atomic_file(cfg.RAW, newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(cfg.COLUMNS)
        writer.writerows(rows)
    return {
        "source": "Open-Meteo Historical Weather API", "url": cfg.API, "model": cfg.MODEL,
        "timezone": cfg.TIMEZONE, "attribution": "Open-Meteo and Copernicus Climate Change Service (ERA5)",
        "license": "CC BY 4.0", "type": "Historical reanalysis estimates", "city_sources": sources,
    }


def acquire(import_path=None, source=None):
    if cfg.RAW.is_file() and import_path is None:
        info = dataset_info(cfg.RAW)
        if cfg.PROVENANCE.is_file() and read_json(cfg.PROVENANCE)["sha256"] == info["sha256"]:
            return read_json(cfg.PROVENANCE)
        raise ValueError("Existing raw CSV lacks matching provenance. Import it explicitly with its real source.")
    if import_path is not None:
        dataset_info(import_path)
        with import_path.open(encoding="utf-8-sig", newline="") as original:
            with atomic_file(cfg.RAW, newline="") as output:
                shutil.copyfileobj(original, output)
        metadata = {"source": source, "type": "Imported historical weather", "model": "See source declaration",
                    "timezone": cfg.TIMEZONE}
    else:
        metadata = download()
    metadata.update(dataset_info(cfg.RAW), acquired_at=datetime.now(UTC).isoformat())
    write_json(cfg.PROVENANCE, metadata)
    return metadata


def main():
    from pathlib import Path
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--import-csv", type=Path)
    parser.add_argument("--source", help="Actual provider, model and attribution of the imported dataset")
    args = parser.parse_args()
    if args.import_csv and not args.source:
        parser.error("--import-csv requires --source.")
    try:
        result = acquire(args.import_csv, args.source)
    except (OSError, ValueError, RuntimeError, csv.Error) as exc:
        parser.exit(1, f"{exc}\nUse --import-csv with a real compatible dataset if the API is unavailable.\n")
    print(f"{result['record_count']:,} records | {result['date_min']} to {result['date_max']} | {result['source']}")


if __name__ == "__main__":
    main()