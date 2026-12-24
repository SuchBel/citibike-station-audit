# Two-minute demo

| Time | Show | Say |
|---|---|---|
| 0:00 | README problem statement | The question: how often does a station let a rider down? |
| 0:15 | Architecture diagram, `python scripts/run.py status` | Poller, Kafka, contract check, Postgres, dbt on Airflow |
| 0:30 | Dashboard: worst stations, hour of day, contract lens | Which stations, when, and what a four-hour rule misses |
| 1:00 | `python scripts/inject_failures.py bad-messages` | Live injection: malformed, late and duplicate messages |
| 1:25 | `raw.dead_letters`, Airflow `quality_checks` red task | Caught and alerted; duplicates stay at zero |
| 1:45 | `docs/results.md` | Latency, duplicates, recovery time, known limits |

Start the pipeline at least 15 minutes beforehand. The alert can take up to two minutes, so start the
injection and keep talking. The consumer-kill test takes about 8 minutes: show its recorded result instead.
