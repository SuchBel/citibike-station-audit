"""Settings come from environment variables, with .env as the local fallback."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
LOGS = ROOT / "logs"

DISCOVERY_URL = os.environ.get("GBFS_DISCOVERY_URL", "https://gbfs.citibikenyc.com/gbfs/gbfs.json")
TOPIC_STATUS = "station_status"
TOPIC_INFO = "station_information"
TOPIC_DLQ = "station_status_dlq"
GROUP_ID = "warehouse-writer"


def load_env(path: Path = ROOT / ".env") -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def pg_params() -> dict:
    load_env()
    return dict(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5433")),
        user=os.environ.get("POSTGRES_USER", "citibike"),
        password=os.environ.get("POSTGRES_PASSWORD", ""),
        dbname=os.environ.get("POSTGRES_DB", "citibike"),
    )


def bootstrap() -> str:
    load_env()
    return os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
