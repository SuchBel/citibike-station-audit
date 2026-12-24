"""The contract is the source of truth. These fail CI when code or dbt drift away from it."""
import copy

import pytest
import yaml

from citibike.config import ROOT
from citibike.contract import build_validator, load_contract

CONTRACT = load_contract()
GOOD = {"polled_at": 1.0, "feed_last_updated": 1, "station": {
    "station_id": "a", "num_bikes_available": 1, "num_bikes_disabled": 0, "num_docks_available": 1,
    "num_docks_disabled": 0, "is_installed": 1, "is_renting": 1, "is_returning": 1, "last_reported": 1}}


def test_good_message_passes():
    assert not list(build_validator().iter_errors(GOOD))


@pytest.mark.parametrize("field", list(CONTRACT["required"]))
def test_missing_required_field_is_rejected(field):
    message = copy.deepcopy(GOOD)
    del message["station"][field]
    assert list(build_validator().iter_errors(message))


@pytest.mark.parametrize("field,value", [("num_bikes_available", -1), ("num_docks_available", "3"),
                                         ("is_renting", 2), ("num_docks_disabled", 501)])
def test_bad_value_is_rejected(field, value):
    message = copy.deepcopy(GOOD)
    message["station"][field] = value
    assert list(build_validator().iter_errors(message))


def test_dbt_freshness_matches_contract():
    sources = yaml.safe_load((ROOT / "dbt/models/sources.yml").read_text())
    table = next(t for t in sources["sources"][0]["tables"] if t["name"] == "station_status")
    freshness = table["config"]["freshness"]
    assert freshness["warn_after"] == {"count": CONTRACT["freshness"]["warn_after_minutes"], "period": "minute"}
    assert freshness["error_after"] == {"count": CONTRACT["freshness"]["error_after_minutes"], "period": "minute"}


def test_dbt_range_tests_match_contract():
    schema = yaml.safe_load((ROOT / "dbt/models/staging/schema.yml").read_text())
    model = next(m for m in schema["models"] if m["name"] == "stg_station_status")
    ranges = {}
    for column in model["columns"]:
        for test in column.get("data_tests", []):
            if isinstance(test, dict) and "within_range" in test:
                args = test["within_range"]["arguments"]
                ranges[column["name"]] = (args["min_value"], args["max_value"])
    numeric = {**CONTRACT["required"], **CONTRACT["optional"]}
    for field, rule in numeric.items():
        if field.startswith("num_"):
            assert ranges.get(field) == (rule["min"], rule["max"]), field
