"""Three deliberate failures, each timed. Run one at a time while the pipeline is up.

usage: python scripts/inject_failures.py kill-consumer | bad-messages | stale-feed | schema-change
Results are appended to data/injections.jsonl.
"""
import json
import os
import signal
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import run as tasks  # noqa: E402
from citibike.config import DATA, TOPIC_STATUS, bootstrap, load_env  # noqa: E402

load_env()

# Re-run under the project's venv if started with another Python (for example VS Code's Run button)
if Path(sys.prefix).resolve() != (ROOT / ".venv").resolve() and Path(tasks.PYTHON).exists() \
        and not os.environ.get("CITIBIKE_NO_REEXEC"):
    import subprocess
    sys.exit(subprocess.call([tasks.PYTHON, __file__, *sys.argv[1:]]))

from confluent_kafka import Consumer, Producer  # noqa: E402

from citibike import warehouse  # noqa: E402

LOG = DATA / "injections.jsonl"


def one(conn, sql, params=()):
    value = conn.execute(sql, params).fetchone()
    conn.commit()
    return value[0] if value else None


def wait_for(condition, timeout, every=5):
    """Seconds until condition() is truthy, or None on timeout."""
    started = time.time()
    while time.time() - started < timeout:
        if condition():
            return round(time.time() - started, 1)
        time.sleep(every)
    return None


def alert_after(conn, since, source_like):
    return one(conn, "select extract(epoch from min(raised_at) - %s)::int from ops.alerts "
                     "where raised_at > %s and source like %s", (since, since, source_like))


def record(result):
    DATA.mkdir(exist_ok=True)
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(result, default=str) + "\n")
    print(json.dumps(result, indent=2, default=str))


def ledger(since_epoch, until_epoch):
    rows = (DATA / "poll_ledger.csv").read_text().splitlines()[1:]
    return {r.split(",")[0]: int(r.split(",")[2]) for r in rows
            if since_epoch <= float(r.split(",")[0]) <= until_epoch}


def missing_and_duplicates(conn, expected: dict):
    missing = duplicates = 0
    for polled_at, sent in expected.items():
        rows, distinct = conn.execute(
            "select count(*), count(distinct station_id) from raw.station_status "
            "where polled_at = to_timestamp(%s)", (float(polled_at),)).fetchone()
        missing += max(0, sent - distinct)
        duplicates += rows - distinct
    conn.commit()
    return missing, duplicates


def kill_consumer(conn, down_seconds=420):
    pid = tasks.pid_of("consumer")
    if not pid:
        sys.exit("consumer is not running")
    since, killed = one(conn, "select now()"), time.time()
    os.kill(pid, signal.SIGTERM if os.name == "nt" else signal.SIGKILL)
    print(f"killed consumer pid {pid}; keeping it down {down_seconds}s while the poller keeps publishing")
    time.sleep(down_seconds)
    detected = alert_after(conn, since, "quality_checks.source_freshness")
    restarted = time.time()
    tasks.start_service("consumer")
    window_end = restarted

    def caught_up():
        return missing_and_duplicates(conn, ledger(killed - 90, window_end))[0] == 0

    recovery = wait_for(caught_up, 600, every=2)
    expected = ledger(killed - 90, window_end)
    missing, duplicates = missing_and_duplicates(conn, expected)
    record({"failure": "kill-consumer", "started": since, "start_epoch": killed, "end_epoch": time.time(),
            "trigger": "killed the consumer process", "down_seconds": down_seconds,
            "alert": "Airflow quality_checks.source_freshness", "detection_seconds": detected,
            "recovery_seconds": recovery, "polls_checked": len(expected), "events_expected": sum(expected.values()),
            "missing": missing, "duplicates": duplicates})


def replayable(limit, older_than):
    """Read real messages back off the topic, byte for byte."""
    consumer = Consumer({"bootstrap.servers": bootstrap(), "group.id": f"replay-{uuid.uuid4()}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([TOPIC_STATUS])
    found, idle = [], 0
    while len(found) < limit and idle < 15:
        message = consumer.poll(1.0)
        if message is None or message.error():
            idle += 1
            continue
        if json.loads(message.value() or b"{}").get("polled_at", 9e18) < older_than:
            found.append((message.key(), message.value()))
    consumer.close()
    return found


def bad_messages(conn):
    tasks.dbt("run")
    cutoff = time.time() - 120
    metrics = lambda: conn.execute(  # noqa: E731
        "select (select count(*) from raw.station_status where polled_at < to_timestamp(%(c)s) and station_id not like 'TEST-%%'),"
        " (select count(*) from analytics.fct_unusable_episodes where episode_end_at < to_timestamp(%(c)s) - interval '5 minutes'),"
        " (select coalesce(sum(duration_seconds),0) from analytics.fct_unusable_episodes where episode_end_at < to_timestamp(%(c)s) - interval '5 minutes')",
        {"c": cutoff}).fetchone()
    before = metrics()
    conn.commit()
    replay = replayable(500, cutoff)
    if not replay:
        sys.exit("nothing to replay yet: let the pipeline run for a few minutes first")
    sample = json.loads(replay[0][1])
    missing_field = json.loads(replay[0][1])
    del missing_field["station"]["num_docks_available"]
    negative = json.loads(replay[0][1])
    negative["station"]["num_bikes_available"] = -4
    malformed = [b"this is not json", json.dumps(missing_field).encode(), json.dumps(negative).encode(),
                 b"{}", json.dumps({**sample, "polled_at": "yesterday"}).encode()]
    late = []
    for i in range(10):
        m = json.loads(replay[0][1])
        m["polled_at"] -= 3 * 3600 + i * 60
        m["feed_last_updated"] -= 3 * 3600 + i * 60
        m["station"]["station_id"] = "TEST-late"
        late.append(json.dumps(m).encode())
    since, started = one(conn, "select now()"), time.time()
    dead_before = one(conn, "select count(*) from raw.dead_letters")
    producer = Producer({"bootstrap.servers": bootstrap()})
    for key, value in replay:
        producer.produce(TOPIC_STATUS, key=key, value=value)
    for value in malformed + late:
        producer.produce(TOPIC_STATUS, value=value)
    producer.flush(30)
    handled = wait_for(lambda: one(conn, "select count(*) from raw.dead_letters") - dead_before >= len(malformed)
                       and one(conn, "select count(*) from raw.station_status where station_id = 'TEST-late'") >= len(late), 180)
    detected = wait_for(lambda: alert_after(conn, since, "quality_checks.dead_letter%") is not None, 300)
    detected = alert_after(conn, since, "quality_checks.dead_letter%") if detected is not None else None
    tasks.dbt("run")
    after = metrics()
    duplicates = one(conn, "select count(*) - count(distinct (station_id, polled_at)) from raw.station_status "
                           "where polled_at < to_timestamp(%s)", (cutoff,))
    dead = one(conn, "select count(*) from raw.dead_letters") - dead_before
    late_in_marts = one(conn, "select count(*) from analytics.fct_unusable_episodes where station_id = 'TEST-late'")
    conn.execute("delete from raw.station_status where station_id = 'TEST-late'")
    conn.commit()
    record({"failure": "bad-messages", "started": since, "start_epoch": started, "end_epoch": time.time(),
            "trigger": "published malformed, late and duplicate messages", "replayed_duplicates": len(replay),
            "malformed": len(malformed), "late": len(late), "dead_lettered": dead, "processed_seconds": handled,
            "alert": "Airflow quality_checks.dead_letter_check", "detection_seconds": detected,
            "duplicates": duplicates, "metrics_before": list(before), "metrics_after": list(after),
            "metrics_unchanged": list(before) == list(after), "late_episodes_in_incremental_marts": late_in_marts})


def bad_feed(conn, mode, name, source):
    since, started = one(conn, "select now()"), time.time()
    flag = DATA / "inject.json"
    flag.write_text(json.dumps({"mode": mode}))
    print(f"poller now injecting '{mode}'; waiting for the alert")
    try:
        wait_for(lambda: alert_after(conn, since, source) is not None, 900)
        detected = alert_after(conn, since, source)
        dead = one(conn, "select count(*) from raw.dead_letters where received_at > %s", (since,))
    finally:
        flag.unlink(missing_ok=True)
    recovery = wait_for(lambda: one(conn, "select now() - max(feed_updated_at) < interval '3 minutes' "
                                          "from raw.station_status"), 600)
    record({"failure": name, "started": since, "start_epoch": started, "end_epoch": time.time(),
            "trigger": f"data/inject.json mode={mode}", "alert": f"Airflow {source}", "detection_seconds": detected,
            "recovery_seconds": recovery, "dead_lettered": dead})


def main():
    actions = {"kill-consumer": kill_consumer, "bad-messages": bad_messages,
               "stale-feed": lambda c: bad_feed(c, "stale", "stale-feed", "quality_checks.source_freshness"),
               "schema-change": lambda c: bad_feed(c, "schema", "schema-change", "quality_checks.dead_letter_check")}
    if len(sys.argv) < 2 or sys.argv[1] not in actions:
        sys.exit(__doc__)
    with warehouse.connect() as conn:
        actions[sys.argv[1]](conn)


if __name__ == "__main__":
    main()
