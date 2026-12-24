"""Turn the YAML contract into a JSON-schema validator for one station record."""
import yaml
from jsonschema import Draft202012Validator

from .config import ROOT

CONTRACT_PATH = ROOT / "contract" / "station_status.yml"


def load_contract(path=CONTRACT_PATH) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _property(rule: dict) -> dict:
    names = {"min": "minimum", "max": "maximum", "allowed": "enum", "min_length": "minLength", "type": "type"}
    return {names[k]: v for k, v in rule.items()}


def build_validator(contract: dict | None = None) -> Draft202012Validator:
    contract = contract or load_contract()
    fields = {**contract["required"], **contract.get("optional", {})}
    station = {
        "type": "object",
        "required": list(contract["required"]),
        "properties": {name: _property(rule) for name, rule in fields.items()},
    }
    return Draft202012Validator({
        "type": "object",
        "required": ["polled_at", "feed_last_updated", "station"],
        "properties": {
            "polled_at": {"type": "number", "minimum": 0},
            "feed_last_updated": {"type": "integer", "minimum": 0},
            "station": station,
        },
    })
