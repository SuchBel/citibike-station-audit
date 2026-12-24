"""Load a small slice of real feed data, shifted to end now. For CI and demos on an EMPTY warehouse."""
import gzip
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from citibike import warehouse  # noqa: E402
from citibike.contract import build_validator  # noqa: E402


def main():
    validator, now = build_validator(), int(time.time())
    with warehouse.connect() as conn:
        warehouse.ensure_schema(conn)
        if conn.execute("select 1 from raw.station_status limit 1").fetchone():
            sys.exit("warehouse already has data; not mixing fixture rows into it")
        rows = []
        with gzip.open(ROOT / "tests/fixtures/station_status.jsonl.gz", "rt") as handle:
            for line in handle:
                item = json.loads(line)
                station, updated = item["station"], now + item["age"]
                station["last_reported"] = (now + station["last_reported"]) if station["last_reported"] <= 0 else station["last_reported"]
                message = {"polled_at": updated + 1, "feed_last_updated": updated, "station": station}
                errors = list(validator.iter_errors(message))
                if errors:
                    sys.exit(f"fixture breaks the contract: {errors[0].message}")
                rows.append(warehouse.status_row(message))
        inserted = warehouse.insert_status(conn, rows)
        info = json.loads((ROOT / "tests/fixtures/station_information.json").read_text())
        with conn.cursor() as cur:
            cur.executemany(warehouse.UPSERT_INFO, info)
        conn.commit()
        print(f"loaded {inserted} rows for {len(info)} stations")


if __name__ == "__main__":
    main()
