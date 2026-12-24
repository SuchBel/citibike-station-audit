# Citi Bike station audit

**How often is each Citi Bike station actually unusable, and is the public feed telling the truth about it?**

> **Status: work in progress.** The pipeline runs end to end. Results from at least a week of data and
> the failure tests on the real stack are still to come.

## The problem

A station fails a rider when it is empty, full, or switched off.

- NYC's Comptroller counted about 11,000 instances in June and July 2023 where a station stayed completely
  empty or full for at least an hour, and reported that rebalancing moves per bike fell 80% from their
  2014-2019 level to 2022 ([report](https://www.comptroller.nyc.gov/reports/riding-forward-overhauling-citi-bikes-contract-for-better-more-equitable-service/)).
- In July 2026 [Streetsblog](https://nyc.streetsblog.org/2026/07/23/citi-bike-nowhere-to-park-lower-manhattan-lyft-docs-bike-share)
  reported the app showing 18 open docks at a Tribeca station where locked, out-of-service bikes blocked them.
- The same article says the city can fine the operator only when a station is unusable for four
  uninterrupted hours ($30 per hour per station), and that about 10% of stations are "never die" stations
  limited to 3% empty/full time between 6 a.m. and midnight, on a list the article does not name.
  **These contract terms come from one news article.** An
  [older Streetsblog article](https://nyc.streetsblog.org/2024/08/22/completely-unreliable-full-citi-bike-docks-cut-off-red-hook-even-more)
  describes different thresholds (one hour by day, two overnight), so treat the four-hour lens as illustrative.

## Architecture

```mermaid
flowchart LR
  G[Citi Bike GBFS feed] --> P[Poller, .venv]
  P --> K[(Kafka: station_status)]
  K --> C[Consumer, .venv<br/>contract check]
  C -->|invalid| D[(dead-letter topic)]
  C -->|idempotent insert| R[(Postgres raw)]
  A[Airflow] -->|dbt run, tests, freshness| R
  R --> M[(dbt marts)]
  M --> S[Streamlit dashboard]
```

Kafka, Postgres and Airflow run in Docker (Airflow does not run natively on Windows). The poller, consumer,
dbt, tests and dashboard run from the project's own `.venv`.

## Measured results

Not measured yet. `python scripts/measure.py` writes [docs/results.md](docs/results.md) from the warehouse.
Final numbers need at least a week of data.

## Failure log

Not run yet on the real stack. `scripts/inject_failures.py` records trigger, alert, detection time and
recovery for each of: killed consumer, bad/late/duplicate messages, stale feed, schema change.

## Decisions and tradeoffs

- **Idempotent writes over exactly-once Kafka.** Offsets are committed after the database commit, so a crash
  re-reads messages, and the key `(station_id, polled_at, last_reported)` makes the re-read a no-op.
- **One YAML contract, checked in code.** A schema registry would be a fourth service for one topic.
  Contract tests fail CI if dbt ranges or freshness drift from the YAML.
- **Event time is the feed's `last_updated`,** not arrival time. Two polls of one snapshot count once.
- **Episodes never bridge silence.** More than 180 s without an observation ends an episode (`data_gap`)
  rather than assuming the station stayed unusable.
- **Late data:** incremental runs re-read the last 120 minutes. Anything older is stored but needs the
  `backfill` DAG (a full refresh).
- **Reconciliation warns, it does not reject.** The public feed often disagrees with published capacity;
  that is a finding, not a bad message.
- **Poller and consumer run on the host** from the project's `.venv`, so they are easy to stop and restart for
  failure tests. Containers with restart policies would survive reboots better.

## What I would change at scale

- Managed Kafka with replication, more partitions keyed by station, and a real schema registry.
- Partition the raw table by day and move old data to object storage.
- Publish only changed station states instead of every station every poll (about 3.6 million events a day now).
- Cost per million events: not worked out yet; it needs measured message sizes and current vendor pricing.

## Known limits

- The feed is polled about once a minute. Outages shorter than that can be missed, and episode start and
  end times are only accurate to about one poll.
- The feed cannot show a dock that it reports as open but that is physically blocked. Unexplained gaps between
  capacity and counts are a lead to investigate, not proof.
- Capacity is the latest published value, applied to past observations.
- The pipeline only runs while the computer is on; a reboot needs the poller and consumer started again.

## How to run it

Needs Docker Desktop, Python 3.10+ and Git.

```
python scripts/run.py setup     # creates .venv, installs, writes .env with a random password
python scripts/run.py up        # Kafka, Postgres, Airflow
python scripts/run.py start     # poller and consumer
python scripts/run.py docs        # dbt docs and lineage graph on http://localhost:8081
python scripts/run.py dashboard # http://localhost:8501
python scripts/run.py status
```

Or open `scripts/check_all.py` in VS Code and press Run: it does the first three, then tests everything and
writes `logs/check_report.txt`. Airflow is at http://localhost:8080 (user `admin`; the password is in the
container log: `docker compose logs airflow`).
