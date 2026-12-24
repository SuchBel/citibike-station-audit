"""The episode model on hand-made sequences. Uses its own database, never the real one."""
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import psycopg
import pytest

from citibike import warehouse
from citibike.config import ROOT, pg_params

TEST_DB = "citibike_test"
T0 = (int(time.time()) // 3600) * 3600 - 6 * 3600


@pytest.fixture()
def db():
    params = pg_params()
    with psycopg.connect(**params, autocommit=True) as admin:
        admin.execute(f"drop database if exists {TEST_DB} with (force)")
        admin.execute(f"create database {TEST_DB}")
    with psycopg.connect(**{**params, "dbname": TEST_DB}) as conn:
        warehouse.ensure_schema(conn)
        yield conn


def add(conn, station, minute, bikes=5, docks=5, renting=True, poll_offset=1):
    at = T0 + minute * 60
    warehouse.insert_status(conn, [{
        "station_id": station, "polled_at": at + poll_offset, "feed_last_updated": at, "last_reported": at,
        "num_bikes_available": bikes, "num_ebikes_available": 0, "num_bikes_disabled": 0,
        "num_docks_available": docks, "num_docks_disabled": 0, "is_installed": True,
        "is_renting": renting, "is_returning": True}])
    conn.commit()


def dbt(*extra):
    exe = shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))
    env = {**os.environ, **{f"POSTGRES_{k}": str(v) for k, v in (
        ("HOST", pg_params()["host"]), ("PORT", pg_params()["port"]), ("USER", pg_params()["user"]),
        ("PASSWORD", pg_params()["password"]), ("DB", TEST_DB))}}
    result = subprocess.run([exe, "run", "--select", "stg_station_status", "fct_unusable_episodes",
                             "--profiles-dir", ".", "--target-path", "target/test", *extra],
                            cwd=ROOT / "dbt", env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout


def episodes(conn):
    rows = conn.execute(
        "select station_id, (extract(epoch from episode_start_at) - %s)::int / 60, "
        "(extract(epoch from episode_end_at) - %s)::int / 60, end_reason, primary_reason "
        "from analytics.fct_unusable_episodes order by 1, 2", (T0, T0)).fetchall()
    conn.commit()
    return rows


def test_runs_recoveries_gaps_and_duplicates(db):
    for m, bikes in enumerate([5, 0, 0, 0, 5, 5]):      # empty at minutes 1-3, usable again at 4
        add(db, "a", m, bikes=bikes)
    add(db, "a", 2, bikes=0, poll_offset=30)             # same snapshot polled twice
    add(db, "a", 2, bikes=0, poll_offset=30)             # exact replay
    add(db, "b", 0, docks=0)                             # full, then 10 minutes of silence
    add(db, "b", 1, docks=0)
    add(db, "b", 11, docks=0)
    add(db, "c", 10, renting=False)                      # still offline at the newest snapshot
    add(db, "c", 11, renting=False)
    dbt()
    assert episodes(db) == [
        ("a", 1, 4, "recovered", "empty"),
        ("b", 0, 1, "data_gap", "full"),
        ("b", 11, 11, "open", "full"),
        ("c", 10, 11, "open", "offline"),
    ]


def test_incremental_matches_full_refresh_with_late_data(db):
    for m in (0, 1, 3, 4):                               # minute 2 is late
        add(db, "a", m, bikes=0)
        add(db, "b", m, bikes=5)
    dbt()
    add(db, "a", 2, bikes=5)                             # late: it splits the episode in two
    add(db, "a", 5, bikes=0)
    add(db, "b", 5, bikes=0)
    dbt()
    incremental = episodes(db)
    dbt("--full-refresh")
    assert incremental == episodes(db)
    assert incremental == [("a", 0, 2, "recovered", "empty"), ("a", 3, 5, "open", "empty"),
                           ("b", 5, 5, "open", "empty")]
