"""Poll the GBFS feeds and publish one Kafka event per station per poll.

Failure injection: data/inject.json with {"mode": "stale"} replays the last good feed body,
and {"mode": "schema"} renames a required field, as an upstream schema change would.
"""
import csv
import gzip
import json
import logging
import os
import time
import urllib.request

from confluent_kafka import Producer

from .config import DATA, DISCOVERY_URL, TOPIC_INFO, TOPIC_STATUS, bootstrap
from .kafka_util import ensure_topics

log = logging.getLogger("poller")
INFO_EVERY_SECONDS = 24 * 3600
LEDGER = DATA / "poll_ledger.csv"


def fetch_json(url: str) -> dict:
    request = urllib.request.Request(url, headers={"Accept-Encoding": "gzip", "User-Agent": "citibike-station-audit"})
    with urllib.request.urlopen(request, timeout=20) as response:
        body = response.read()
        if response.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    return json.loads(body)


def feed_urls() -> dict:
    feeds = fetch_json(DISCOVERY_URL)["data"]["en"]["feeds"]
    return {feed["name"]: feed["url"] for feed in feeds}


def inject_mode() -> str | None:
    try:
        return json.loads((DATA / "inject.json").read_text(encoding="utf-8")).get("mode")
    except (OSError, ValueError):
        return None


def status_messages(feed: dict, polled_at: float, mode: str | None = None):
    for station in feed["data"]["stations"]:
        if mode == "schema":
            station = dict(station)
            station["docks_available"] = station.pop("num_docks_available", None)
        yield station.get("station_id", ""), {
            "polled_at": polled_at, "feed_last_updated": feed["last_updated"], "station": station}


def publish(producer: Producer, topic: str, messages) -> int:
    """Return the number of messages the broker acknowledged."""
    delivered = [0]

    def on_delivery(error, _message):
        if error is None:
            delivered[0] += 1
        else:
            log.error("delivery failed: %s", error)

    for key, value in messages:
        producer.produce(topic, key=key, value=json.dumps(value).encode(), on_delivery=on_delivery)
        producer.poll(0)
    producer.flush(30)
    return delivered[0]


def record_poll(polled_at: float, feed_updated: int, sent: int) -> None:
    """Local ledger, independent of Kafka and Postgres, used to prove there are no gaps."""
    new = not LEDGER.exists()
    with LEDGER.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        if new:
            writer.writerow(["polled_at", "feed_last_updated", "messages"])
        writer.writerow([f"{polled_at:.3f}", feed_updated, sent])


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    DATA.mkdir(exist_ok=True)
    (DATA / "poller.pid").write_text(str(os.getpid()))
    ensure_topics()
    producer = Producer({"bootstrap.servers": bootstrap(), "enable.idempotence": True, "compression.type": "gzip",
                         "queue.buffering.max.messages": 200000})
    urls, next_info, last_good, interval = None, 0.0, None, 60
    while True:
        started = time.time()
        try:
            urls = urls or feed_urls()
            if started >= next_info:
                stations = fetch_json(urls["station_information"])["data"]["stations"]
                publish(producer, TOPIC_INFO, ((s["station_id"], s) for s in stations))
                next_info = started + INFO_EVERY_SECONDS
            mode = inject_mode()
            feed = last_good if mode == "stale" and last_good else fetch_json(urls["station_status"])
            if mode is None:
                last_good = feed
            interval = max(int(feed.get("ttl") or 60), 20)
            polled_at = round(time.time(), 3)
            sent = publish(producer, TOPIC_STATUS, status_messages(feed, polled_at, mode))
            record_poll(polled_at, feed["last_updated"], sent)
            log.info("published %d events, feed age %.0fs%s", sent, polled_at - feed["last_updated"],
                     f", injected={mode}" if mode else "")
        except Exception:
            log.exception("poll failed, retrying at the next interval")
        time.sleep(max(0.0, started + interval - time.time()))


if __name__ == "__main__":
    main()
