"""Validate events against the contract and write them to Postgres.

Offsets are committed only after the database commit, so a crash means messages are read
again, and the primary key turns the second read into a no-op.
"""
import json
import logging
import os
import time

from confluent_kafka import Consumer, Producer

from . import warehouse
from .config import DATA, GROUP_ID, TOPIC_DLQ, TOPIC_INFO, TOPIC_STATUS, bootstrap
from .contract import build_validator
from .kafka_util import ensure_topics

log = logging.getLogger("consumer")


def parse(raw: bytes, validator):
    """Return (message, None) or (None, reason)."""
    try:
        message = json.loads(raw)
    except (ValueError, TypeError) as error:
        return None, f"not JSON: {error}"
    problem = next(iter(validator.iter_errors(message)), None)
    if problem:
        where = ".".join(str(p) for p in problem.absolute_path) or "message"
        return None, f"contract violation at {where}: {problem.message}"[:500]
    return message, None


def run(validator) -> None:
    consumer = Consumer({"bootstrap.servers": bootstrap(), "group.id": GROUP_ID,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "session.timeout.ms": 10000, "heartbeat.interval.ms": 3000})
    dead_producer = Producer({"bootstrap.servers": bootstrap()})
    conn = warehouse.connect()
    try:
        warehouse.ensure_schema(conn)
        consumer.subscribe([TOPIC_STATUS, TOPIC_INFO])
        while True:
            batch = consumer.consume(num_messages=3000, timeout=1.0)
            if not batch:
                continue
            for record in batch:
                if record.error():
                    log.warning("kafka: %s", record.error())
            batch = [record for record in batch if not record.error()]
            if not batch:
                continue
            status, info, dead = [], [], []
            for record in batch:
                if record.topic() == TOPIC_INFO:
                    info.append(warehouse.info_row(json.loads(record.value())))
                    continue
                message, reason = parse(record.value(), validator)
                if reason:
                    dead.append((record, reason))
                else:
                    status.append(warehouse.status_row(message))
            inserted = warehouse.insert_status(conn, status)
            with conn.cursor() as cur:
                if info:
                    cur.executemany(warehouse.UPSERT_INFO, info)
                for record, reason in dead:
                    payload = record.value().decode("utf-8", "replace").replace("\x00", "")[:4000]
                    cur.execute(warehouse.INSERT_DEAD,
                                (record.topic(), record.partition(), record.offset(), reason, payload))
                    dead_producer.produce(TOPIC_DLQ, value=record.value(), headers={"reason": reason.encode()})
            conn.commit()
            dead_producer.flush(30)
            consumer.commit(asynchronous=False)
            log.info("read %d, inserted %d, duplicates %d, dead-lettered %d",
                     len(batch), inserted, len(status) - inserted, len(dead))
    finally:
        conn.close()
        consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    DATA.mkdir(exist_ok=True)
    (DATA / "consumer.pid").write_text(str(os.getpid()))
    ensure_topics()
    validator = build_validator()
    while True:
        try:
            run(validator)
        except Exception:
            log.exception("consumer failed, reconnecting in 5s (uncommitted messages will be re-read)")
            time.sleep(5)


if __name__ == "__main__":
    main()
