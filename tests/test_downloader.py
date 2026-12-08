from copy import deepcopy
from datetime import date

import pytest

import config as cfg
from src.download_data import dataset_info, request_weather, validate_daily

DAY = date(2020, 1, 1)


def payload():
    names = list(cfg.VARIABLES)
    return {"timezone": cfg.TIMEZONE, "daily_units": dict(zip(names, ["°C", "°C", "°C", "mm", "%"])),
            "daily": {"time": [str(DAY)], **{key: [None] for key in names}}}


def test_read_response_and_preserve_missing():
    assert validate_daily(payload(), DAY, DAY)["rain_sum"] == [None]


@pytest.mark.parametrize("key,value", [("time", ["2020-01-02"]), ("rain_sum", []),
                                       ("rain_sum", ["0"]), ("rain_sum", [float("inf")])])
def test_reject_bad_responses(key, value):
    response = deepcopy(payload())
    response["daily"][key] = value
    with pytest.raises(ValueError):
        validate_daily(response, DAY, DAY)


def test_hourly_humidity_fallback():
    response = payload()
    response["hourly_units"] = {"relative_humidity_2m": "%"}
    response["hourly"] = {"time": [f"{DAY}T{hour:02d}:00" for hour in range(24)],
                          "relative_humidity_2m": [40] * 12 + [80] * 12}
    result = validate_daily(response, DAY, DAY, hourly=True)
    assert result["relative_humidity_2m_mean"] == [60]
    response["hourly"]["relative_humidity_2m"][0] = None
    assert validate_daily(response, DAY, DAY, hourly=True)["relative_humidity_2m_mean"] == [None]


def test_invalid_schema_and_empty_csv(tmp_path):
    path = tmp_path / "source.csv"
    path.write_text("not,the,header\n")
    with pytest.raises(ValueError, match="CSV header"):
        dataset_info(path)
    path.write_text(",".join(cfg.COLUMNS) + "\n")
    with pytest.raises(ValueError, match="no observations"):
        dataset_info(path)


def test_bounded_network_retries(monkeypatch):
    import requests
    attempts = []

    class FailingSession:
        def get(self, *args, **kwargs):
            attempts.append(kwargs["timeout"])
            raise requests.ConnectionError("offline")

    monkeypatch.setattr("src.download_data.time.sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="offline"):
        request_weather(FailingSession(), {})
    assert attempts == [cfg.API_TIMEOUT] * cfg.API_RETRIES