from pathlib import Path

import pandas as pd
import pytest

from src import analytics, cleaning
from src.spark_pipeline import spark_session

FIXTURE = Path(__file__).parent / "fixtures" / "weather_known_answer.csv"


def pytest_addoption(parser):
    parser.addoption("--live", action="store_true", help="Run real API/HDFS/browser-server integration tests.")


def pytest_collection_modifyitems(config, items):
    if not config.getoption("--live"):
        for item in items:
            if "live" in item.keywords:
                item.add_marker(pytest.mark.skip(reason="Requires an active real project cluster and --live."))


@pytest.fixture(scope="session")
def spark():
    session = spark_session("ClimateScope known-answer tests")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def known(spark):
    records = [(line,) for line in FIXTURE.read_text().splitlines()[1:]]
    raw = cleaning.parse(spark.createDataFrame(records, "value string"))
    accepted, rejects, quality = cleaning.clean(raw)
    return accepted, rejects, quality


@pytest.fixture(scope="session")
def months(known):
    aggregation = analytics.monthly(known[0])
    return pd.DataFrame.from_records([row.asDict() for row in aggregation.collect()]).assign(
        date_min=lambda f: pd.to_datetime(f.date_min), date_max=lambda f: pd.to_datetime(f.date_max))