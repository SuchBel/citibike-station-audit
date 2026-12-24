"""Step 0: profile the saved snapshots. Usage: python step0/profile_feed.py data/step0"""
import csv, gzip, json, sys
from collections import Counter, defaultdict
from multiprocessing import Pool
from pathlib import Path

BA, BD, DA, DD = KEYS = ("num_bikes_available", "num_bikes_disabled", "num_docks_available", "num_docks_disabled")


def load(p):
    with gzip.open(p, "rt", encoding="utf-8") as f:
        d = json.load(f)
    return d["last_updated"], [
        (s["station_id"], *(s.get(k) for k in KEYS), s["is_installed"], s["is_renting"],
         s["is_returning"], s["last_reported"]) for s in d["data"]["stations"]]


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))] if xs else None


def share(n, d):
    return f"{n:,} / {d:,} ({100 * n / d:.2f}%)" if d else "n/a"


def main(root):
    # capacity can change during the run: use the newest info file at or before each snapshot
    infos = []
    for p in sorted((root / "info").glob("*.gz")):
        with gzip.open(p, "rt", encoding="utf-8") as f:
            infos.append((int(p.name.split(".")[0]), {s["station_id"]: s.get("capacity") for s in json.load(f)["data"]["stations"]}))
    files = sorted((root / "status").glob("*.gz"))
    c, resid, ages = Counter(), Counter(), Counter()
    updates, counts = [], []
    changes, seen, over = Counter(), Counter(), Counter()
    ever, last = defaultdict(set), {}
    with Pool(4) as pool:
        for p, (upd, rows) in zip(files, pool.imap(load, files, chunksize=8)):
            t = int(p.name.split(".")[0])
            cap = next((m for ts, m in reversed(infos) if ts <= t), infos[0][1])
            updates.append(upd); counts.append(len(rows))
            for sid, ba, bd, da, dd, inst, rent, ret, rep in rows:
                c["rows"] += 1
                vals = (ba, bd, da, dd)
                if None in vals:
                    c["null_count"] += 1; continue
                if sid in last:
                    if last[sid][0] != vals: changes[sid] += 1
                    if rep < last[sid][1]: c["reported_backwards"] += 1
                    if rep == last[sid][1] and last[sid][0] != vals: c["changed_same_reported"] += 1
                last[sid] = (vals, rep); seen[sid] += 1
                if not inst:
                    c["not_installed"] += 1; continue
                c["installed"] += 1
                for k, v in zip(KEYS, vals):
                    if v > 0: c[k] += 1; ever[k].add(sid)
                if ba == 0: c["empty"] += 1
                if da == 0: c["full"] += 1
                if not (rent and ret): c["not_renting_or_returning"] += 1
                if rep <= 86400: c["placeholder_reported"] += 1
                else: ages[upd - rep] += 1
                k = cap.get(sid)
                if k is None: c["no_capacity"] += 1; continue
                r = k - sum(vals); resid[r] += 1
                if r < 0: over[sid] += 1
    gaps = [b - a for a, b in zip(updates, updates[1:])]
    n = c["installed"]
    print(f"snapshots {len(files)}, span {(updates[-1] - updates[0]) / 3600:.2f} h, stations min/max {min(counts)}/{max(counts)}")
    print("seconds between feed updates p50/p95/max:", pct(gaps, .5), pct(gaps, .95), max(gaps, default=None), "| gaps >120s:", sum(g > 120 for g in gaps))
    with open(root / "polls.csv", encoding="utf-8") as f:
        polls = list(csv.DictReader(f))
    print("polls", len(polls), "http", dict(Counter(x["http_status"] for x in polls)), "errors", sum(bool(x["error"]) for x in polls))
    print("station-snapshots", f"{c['rows']:,}", "installed", f"{n:,}", "null counts", c["null_count"])
    for k in KEYS: print(f"  {k} > 0: {share(c[k], n)}; stations ever: {len(ever[k])}")
    for k in ("empty", "full", "not_renting_or_returning", "placeholder_reported", "no_capacity"): print(f"  {k}: {share(c[k], n)}")
    m = sum(resid.values())
    print("reconciliation, capacity - (4 counts): exact", share(resid[0], m), "| within 1", share(sum(resid[i] for i in (-1, 0, 1)), m))
    print("  capacity larger", share(sum(v for r, v in resid.items() if r > 0), m), "| capacity smaller", share(sum(v for r, v in resid.items() if r < 0), m), "on", len(over), "stations")
    print("  top residuals", resid.most_common(10))
    xs = sorted(ages.elements())
    print("age of last_reported vs last_updated, s:", {p: pct(xs, p) for p in (.5, .95, .99, 1)}, ">5 min", share(sum(x > 300 for x in xs), len(xs)), "| negative", sum(x < 0 for x in xs))
    print("last_reported went backwards", c["reported_backwards"], "| counts changed with same last_reported", c["changed_same_reported"])
    print("stations whose counts never changed", sum(changes[s] == 0 for s in seen), "of", len(seen))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
