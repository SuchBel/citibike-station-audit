"""The measured numbers, straight from the warehouse. Writes docs/results.md.
usage: python scripts/measure.py [--counts]"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from citibike.config import DATA  # noqa: E402

python = ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
if Path(sys.prefix).resolve() != (ROOT / ".venv").resolve() and python.exists() \
        and not os.environ.get("CITIBIKE_NO_REEXEC"):
    sys.exit(subprocess.call([str(python), __file__, *sys.argv[1:]]))

from citibike import warehouse  # noqa: E402


def injections():
    try:
        return [json.loads(line) for line in (DATA / "injections.jsonl").read_text().splitlines() if line]
    except OSError:
        return []


def row(conn, sql, params=()):
    return conn.execute(sql, params).fetchone()


def main():
    with warehouse.connect() as conn:
        raw, polls, first, last = row(conn, "select count(*), count(distinct polled_at), min(feed_updated_at), "
                                            "max(feed_updated_at) from raw.station_status")
        dead = row(conn, "select count(*) from raw.dead_letters")[0]
        print(f"raw rows {raw:,}  polls {polls}  from {first} to {last}  dead letters {dead}")
        if "--counts" in sys.argv:
            return
        tests = injections()
        excluded = " and ".join(f"not (p.polled_at between to_timestamp({t['start_epoch']}) "
                                f"and to_timestamp({t['end_epoch']}))" for t in tests) or "true"
        latency = row(conn, f"""
            with p as (select distinct polled_at from raw.station_status),
            f as (select p.polled_at, min(b.built_at) as built_at from p
                  join ops.mart_builds b on b.max_polled_at >= p.polled_at
                  where {excluded} group by 1)
            select percentile_cont(0.95) within group (order by extract(epoch from built_at - polled_at)), count(*)
            from f""")
        episodes = row(conn, "select count(*) from analytics.fct_unusable_episodes")[0]
        quality = row(conn, "select sum(snapshots), sum(not_exact), sum(fails_reconciliation), sum(stale_reported) "
                            "from analytics.mart_data_quality_hourly")
    last_of = {t["failure"]: t for t in tests}
    bad, killed = last_of.get("bad-messages"), last_of.get("kill-consumer")
    days = (last - first).total_seconds() / 86400 if first else 0
    pct = lambda n: f"{100 * float(n) / float(quality[0]):.2f}%" if quality[0] else "not measured"  # noqa: E731
    lines = [
        "# Measured results", "",
        f"Generated {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC from {days:.2f} days of data "
        f"({first} to {last}).", "",
        "| Measure | Value |", "|---|---|",
        f"| p95 latency, poll to queryable mart | " + (f"{latency[0]:.0f} s over {latency[1]:,} polls |" if latency[0] is not None else "not measured |"),
        f"| Duplicates after replaying {bad['replayed_duplicates']} messages | {bad['duplicates']} |" if bad else "| Duplicates after replay | not measured |",
        f"| Recovery time after consumer failure | {killed['recovery_seconds']} s (missing {killed['missing']}, duplicates {killed['duplicates']}) |" if killed else "| Recovery time after consumer failure | not measured |",
        f"| Unusable episodes detected | {episodes:,} |",
        f"| Station snapshots not matching capacity exactly | {pct(quality[1] or 0)} |",
        f"| Station snapshots failing reconciliation (off by more than 1) | {pct(quality[2] or 0)} |",
        f"| Station snapshots with last_reported over 5 min old | {pct(quality[3] or 0)} |",
        "", "## Failure log", ""]
    lines += [f"- {json.dumps(t)}" for t in tests] or ["No failures injected yet."]
    if days < 7:
        lines.insert(4, "**Preliminary: less than the planned 7 days of data.**\n")
    (ROOT / "docs" / "results.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
