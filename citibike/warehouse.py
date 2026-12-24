"""Idempotent writes: replaying a message can never create a second row."""
import psycopg

from .config import ROOT, pg_params

INSERT_STATUS = """
insert into raw.station_status (station_id, polled_at, last_reported, feed_updated_at,
    num_bikes_available, num_ebikes_available, num_bikes_disabled, num_docks_available,
    num_docks_disabled, is_installed, is_renting, is_returning)
values (%(station_id)s, to_timestamp(%(polled_at)s), to_timestamp(%(last_reported)s),
    to_timestamp(%(feed_last_updated)s), %(num_bikes_available)s, %(num_ebikes_available)s,
    %(num_bikes_disabled)s, %(num_docks_available)s, %(num_docks_disabled)s,
    %(is_installed)s, %(is_renting)s, %(is_returning)s)
on conflict (station_id, polled_at, last_reported) do nothing
"""

UPSERT_INFO = """
insert into raw.station_information (station_id, name, lat, lon, capacity, region_id)
values (%(station_id)s, %(name)s, %(lat)s, %(lon)s, %(capacity)s, %(region_id)s)
on conflict (station_id) do update set name = excluded.name, lat = excluded.lat,
    lon = excluded.lon, capacity = excluded.capacity, region_id = excluded.region_id, updated_at = now()
"""

INSERT_DEAD = """
insert into raw.dead_letters (topic, kafka_partition, kafka_offset, reason, payload)
values (%s, %s, %s, %s, %s) on conflict do nothing
"""


def connect() -> psycopg.Connection:
    return psycopg.connect(**pg_params(), connect_timeout=10)


def ensure_schema(conn) -> None:
    conn.execute((ROOT / "sql" / "init.sql").read_text(encoding="utf-8"))
    conn.commit()


def status_row(message: dict) -> dict:
    station = message["station"]
    return {
        "station_id": station["station_id"],
        "polled_at": message["polled_at"],
        "feed_last_updated": message["feed_last_updated"],
        "last_reported": station["last_reported"],
        "num_bikes_available": station["num_bikes_available"],
        "num_ebikes_available": station.get("num_ebikes_available"),
        "num_bikes_disabled": station["num_bikes_disabled"],
        "num_docks_available": station["num_docks_available"],
        "num_docks_disabled": station["num_docks_disabled"],
        "is_installed": bool(station["is_installed"]),
        "is_renting": bool(station["is_renting"]),
        "is_returning": bool(station["is_returning"]),
    }


def info_row(station: dict) -> dict:
    return {k: station.get(k) for k in ("station_id", "name", "lat", "lon", "capacity", "region_id")}


def insert_status(conn, rows: list[dict]) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(INSERT_STATUS, rows)
        return cur.rowcount
