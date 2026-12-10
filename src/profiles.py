"""Isolate the original daily demo from each configured ERA5 hourly scope."""
import hashlib
import json
import os
import re
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import config as cfg


@dataclass(frozen=True)
class HourlyProfile:
    cities: tuple
    start: date
    end: date

    @property
    def expected_days(self):
        return len(self.cities) * ((self.end - self.start).days + 1)

    @property
    def key(self):
        identity = json.dumps([str(self.start), str(self.end), self.cities], sort_keys=True)
        return hashlib.sha256(identity.encode()).hexdigest()[:16]

    @property
    def home(self):
        return Path(os.getenv("CLIMATESCOPE_HOURLY_DATA", str(cfg.DATA / "hourly"))).resolve()

    @property
    def output(self):
        return self.home / "profiles" / self.key / "output"

    @property
    def validation(self):
        return self.output.parent / "validation"

    @property
    def hdfs_base(self):
        # A sibling namespace ensures the daily demo stays available.
        return f"{cfg.HDFS_BASE}-hourly/{self.key}"

    def batches(self):
        for year in range(self.start.year, self.end.year + 1):
            start = max(self.start, date(year, 1, 1))
            end = min(self.end, date(year, 12, 31))
            for city in self.cities:
                yield Batch(city, start, end)


@dataclass(frozen=True)
class Batch:
    city: dict
    start: date
    end: date

    @property
    def hours(self):
        return ((self.end - self.start).days + 1) * 24

    @property
    def path(self):
        slug = re.sub(r"[^a-z0-9]+", "-", self.city["name"].casefold()).strip("-")
        coords = f"{self.city['latitude']},{self.city['longitude']}"
        grid = hashlib.sha256(coords.encode()).hexdigest()[:10]
        return Path(f"city={slug}-{grid}") / f"year={self.start.year}" / f"{self.start}_{self.end}.csv"


def hourly_profile():
    path = Path(os.getenv("CLIMATESCOPE_HOURLY_CATALOG", str(cfg.ROOT / "cities_era5.json")))
    catalog = json.loads(path.read_text(encoding="utf-8"))
    names = [item["name"] for item in catalog]
    if len(set(names)) != len(names) or not names:
        raise ValueError("The city catalog must contain unique city names.")
    for item in catalog:
        if not str(item["name"]).strip() or not (-90 <= item["latitude"] <= 90 and -180 <= item["longitude"] <= 180):
            raise ValueError(f"Invalid coordinates for {item['name']}.")
    configured = os.getenv("CLIMATESCOPE_HOURLY_CITIES")
    if configured is not None:
        selected = {city.strip() for city in configured.split(",") if city.strip()}
        if not selected or not selected.issubset(names):
            raise ValueError(f"Choose known hourly cities. Unknown: {', '.join(sorted(selected - set(names)))}.")
        catalog = [item for item in catalog if item["name"] in selected]
    start = date.fromisoformat(os.getenv("CLIMATESCOPE_HOURLY_START", "2016-01-01"))
    end = date.fromisoformat(os.getenv("CLIMATESCOPE_HOURLY_END", "2025-12-31"))
    if end < start:
        raise ValueError("The hourly profile end must be on or after the start.")
    return HourlyProfile(tuple(catalog), start, end)


def selected_profile():
    key = os.getenv("CLIMATESCOPE_PROFILE", "expanded")
    if key not in {"demo", "expanded"}:
        raise ValueError("CLIMATESCOPE_PROFILE must be demo or expanded.")
    return hourly_profile() if key == "expanded" else None


def output_for(profile):
    return profile.output if profile else cfg.OUTPUT


def validation_for(profile):
    return profile.validation if profile else cfg.VALIDATION
