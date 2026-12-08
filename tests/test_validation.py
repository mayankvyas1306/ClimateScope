import pytest

from src.validate_results import compare


@pytest.mark.parametrize("expected,actual,exact,status", [
    (1, 1, True, "PASS"), (1, 2, True, "FAIL"),
    (3.2, 3.2000000001, False, "PASS"), (3.2, 3.3, False, "FAIL"),
    (float("nan"), float("nan"), False, "PASS"), (2, float("nan"), False, "FAIL"),
])
def test_independent_check_tolerance(expected, actual, exact, status):
    records = []
    compare(records, "metric", expected, actual, exact)
    assert records[0]["status"] == status