"""Download verified Open-Meteo ERA5 hourly CSV batches and resume from cache."""
import argparse
import csv
import fcntl
import hashlib
import json
import math
import os
import time
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

import config as cfg
from src.profiles import hourly_profile
from src.storage import atomic_file, read_json, sha256, write_json

VARIABLES = {"temperature_2m": "°C", "rain": "mm", "relative_humidity_2m": "%"}
COLUMNS = ("timestamp", "city", "latitude", "longitude", "temperature", "rainfall", "humidity")
# Rolling windows are more conservative than resetting counters on wall-clock boundaries.
LIMITS = ((60, 560), (3600, 4800), (86400, 9600))


class QuotaPause(RuntimeError):
    pass


class Ledger:
    def __init__(self, path):
        self.path = path

    def reserve(self, weight):
        with self.path.open("a+", encoding="ascii") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            now = time.time()
            stream.seek(0)
            entries = [(float(t), int(w)) for t, w in (line.split() for line in stream) if float(t) > now - 86400]
            delay = 0
            for seconds, allowance in LIMITS:
                recent = [(t, w) for t, w in entries if t > now - seconds]
                over = sum(w for _, w in recent) + weight - allowance
                if over > 0:
                    for stamp, prior_weight in recent:
                        over -= prior_weight
                        if over <= 0:
                            break
                    delay = max(delay, 1, math.ceil(stamp + seconds - now))
            if delay:
                return delay
            stream.seek(0, 2)
            stream.write(f"{now:.6f} {weight}\n")
            stream.flush()
        return 0


def validate_hourly(payload, batch):
    if not isinstance(payload, dict) or payload.get("error") or payload.get("timezone") != cfg.TIMEZONE:
        raise ValueError("Expected an hourly Asia/Kolkata archive response.")
    tz = ZoneInfo(cfg.TIMEZONE)
    first = datetime.combine(batch.start, datetime.min.time(), tzinfo=tz)
    if payload.get("utc_offset_seconds") != first.utcoffset().total_seconds():
        raise ValueError("Unexpected UTC offset in the archive response.")
    dates = [(first + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(batch.hours)]
    hourly, units = payload.get("hourly"), payload.get("hourly_units")
    if not isinstance(hourly, dict) or not isinstance(units, dict) or hourly.get("time") != dates:
        raise ValueError("Missing, repeated, or out-of-order API timestamps.")
    for field, unit in VARIABLES.items():
        values = hourly.get(field)
        if units.get(field) != unit or not isinstance(values, list) or len(values) != batch.hours:
            raise ValueError(f"Unexpected archive units or length for {field}.")
        if any(value is not None and (type(value) not in (int, float) or not math.isfinite(value))
               for value in values):
            raise ValueError(f"Unexpected archive values for {field}.")
    lat, lon = payload.get("latitude"), payload.get("longitude")
    if type(lat) not in (int, float) or type(lon) not in (int, float) or not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("The archive response has invalid model grid coordinates.")
    if abs(lat - batch.city["latitude"]) > 1 or abs(lon - batch.city["longitude"]) > 1:
        raise ValueError("The archive returned a different model grid location.")
    return hourly


def request_parameters(batch):
    return dict(latitude=batch.city["latitude"], longitude=batch.city["longitude"],
                start_date=str(batch.start), end_date=str(batch.end), timezone=cfg.TIMEZONE,
                models=cfg.MODEL, hourly=",".join(VARIABLES))


def acquire_batch(session, batch, path, ledger, max_wait):
    params = request_parameters(batch)
    # One location, one model and three hourly variables. Round weight up per request.
    weight = math.ceil(batch.hours / (24 * 14))
    for attempt in range(cfg.API_RETRIES):
        while delay := ledger.reserve(weight):
            if delay > max_wait:
                resume = datetime.fromtimestamp(time.time() + delay, UTC).astimezone(ZoneInfo(cfg.TIMEZONE))
                raise QuotaPause(f"Weighted budget reached. Resume at or after {resume:%Y-%m-%d %H:%M:%S %Z}.")
            print(f"Pacing requests for {delay}s to respect Open-Meteo limits.", flush=True)
            time.sleep(delay)
        try:
            response = session.get(cfg.API, params=params, timeout=cfg.API_TIMEOUT)
            if response.status_code == 429:
                retry = response.headers.get("Retry-After")
                if retry and retry.isdigit():
                    delay = int(retry)
                elif retry:
                    delay = max(1, math.ceil(parsedate_to_datetime(retry).timestamp() - time.time()))
                else:
                    # The service does not always name the exhausted window.
                    raise QuotaPause(f"Open-Meteo HTTP 429. Resume after the provider quota resets. Details: {response.text[:200]}")
                if delay > max_wait or attempt == cfg.API_RETRIES - 1:
                    raise QuotaPause(f"Open-Meteo HTTP 429. Retry after {delay}s.")
                time.sleep(delay)
                continue
            if 400 <= response.status_code < 500:
                raise ValueError(f"Open-Meteo returned HTTP {response.status_code}: {response.text[:200]}")
            response.raise_for_status()
            payload = response.json()
            hourly = validate_hourly(payload, batch)
            break
        except requests.RequestException:
            if attempt == cfg.API_RETRIES - 1:
                raise
            time.sleep(2 ** attempt)
    with atomic_file(path, newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(COLUMNS)
        city = batch.city
        for timestamp, temperature, rainfall, humidity in zip(hourly["time"], *(hourly[name] for name in VARIABLES)):
            writer.writerow((timestamp, city["name"], city["latitude"], city["longitude"],
                             temperature, rainfall, humidity))
    info = {"path": batch.path.as_posix(), "city": batch.city["name"], "start": str(batch.start),
            "end": str(batch.end), "hours": batch.hours, "sha256": sha256(path), "bytes": path.stat().st_size,
            "model_grid": [payload["latitude"], payload["longitude"]], "requested": params,
            "downloaded_at": datetime.now(UTC).isoformat()}
    write_json(path.with_suffix(".json"), info)
    return info


def cached(profile, batch):
    path = profile.home / "raw" / batch.path
    try:
        info = read_json(path.with_suffix(".json"))
        if (info["path"] == batch.path.as_posix() and info["hours"] == batch.hours
                and info["city"] == batch.city["name"] and info["start"] == str(batch.start)
                and info["end"] == str(batch.end) and info["requested"] == request_parameters(batch)
                and info["bytes"] == path.stat().st_size and info["sha256"] == sha256(path)):
            return info
    except (FileNotFoundError, ValueError, KeyError):
        pass
    return None


def manifest(profile, require_complete=True):
    complete = [info for batch in profile.batches() if (info := cached(profile, batch))]
    count = sum(info["hours"] for info in complete)
    if require_complete and count != profile.expected_days * 24:
        raise ValueError(f"Verified cache has {count:,}/{profile.expected_days * 24:,} hours. Resume the download, or explicitly use --allow-partial.")
    return {"source": "Open-Meteo Historical Weather API", "url": cfg.API, "model": cfg.MODEL,
            "timezone": cfg.TIMEZONE, "type": "Hourly historical reanalysis estimates", "license": "CC BY 4.0",
            "attribution": "Open-Meteo and Copernicus Climate Change Service (ERA5)",
            "coordinate_source": "GeoNames (CC BY 4.0), https://www.geonames.org/",
            "units": VARIABLES, "city_catalog": profile.cities, "start": str(profile.start), "end": str(profile.end),
            "expected_hours": profile.expected_days * 24, "expected_days": profile.expected_days,
            "record_count": count, "complete": count == profile.expected_days * 24, "batches": complete}


def source_fingerprint(source):
    entries = [(batch["path"], batch["sha256"]) for batch in source["batches"]]
    return hashlib.sha256(json.dumps(entries).encode()).hexdigest()


def download_order(profile):
    """Fill each city's date range so a quota pause still leaves recent years available."""
    city_order = {city["name"]: index for index, city in enumerate(profile.cities)}
    return sorted(profile.batches(), key=lambda batch: (city_order[batch.city["name"]], batch.start))


def download(profile, *, max_wait, batch_limit):
    profile.home.mkdir(parents=True, exist_ok=True)
    # Shared across scopes and resumptions on the same installation.
    ledger_path = Path(os.getenv("CLIMATE_HOME", str(profile.home))) / "open-meteo-quota.tsv"
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    ledger = Ledger(ledger_path)
    with (profile.home / ".download.lock").open("a") as lock, requests.Session() as session:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pending, observed = [], 0
        for batch in download_order(profile):
            info = cached(profile, batch)
            if info:
                observed += info["hours"]
            else:
                pending.append(batch)
        for batch in pending[:batch_limit or len(pending)]:
            info = acquire_batch(session, batch, profile.home / "raw" / batch.path, ledger, max_wait)
            observed += info["hours"]
            print(f"{info['city']} {info['start']} to {info['end']} | {info['hours']:,} rows | "
                  f"{observed:,}/{profile.expected_days * 24:,} verified", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-wait", type=int, default=90, help="Maximum individual quota delay to wait out in seconds.")
    parser.add_argument("--batch-limit", type=int, default=0, help="Maximum new city-year batches; 0 means no batch limit.")
    parser.add_argument("--status", action="store_true", help="Verify existing cache without making API calls.")
    args = parser.parse_args()
    if args.max_wait < 0 or args.batch_limit < 0:
        parser.error("Limits must be non-negative.")
    try:
        profile = hourly_profile()
        code = 0
        try:
            if not args.status:
                download(profile, max_wait=args.max_wait, batch_limit=args.batch_limit)
        except QuotaPause as exc:
            print(exc, flush=True)
            code = 75
        except KeyboardInterrupt:
            print("Download interrupted. Verified batches remain available.", flush=True)
            code = 130
        finally:
            source = manifest(profile, require_complete=False)
            write_json(profile.output.parent / "cache_manifest.json", source)
            print(f"{source['record_count']:,}/{source['expected_hours']:,} verified hourly records, "
                  f"{len(source['batches'])} batches, profile {profile.key}", flush=True)
        return code
    except (OSError, RuntimeError, ValueError, requests.RequestException) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
