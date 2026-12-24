"""Step 0: save every distinct station_status snapshot for a fixed time, then exit.

Standard library only. Polls with If-None-Match, so unchanged feeds cost no download.
Usage: python step0/sample_feed.py --hours 24 --out data/step0
"""
import argparse, csv, gzip, json, time, urllib.error, urllib.request
from pathlib import Path

DISCOVERY = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"


def fetch(url, etag=None):
    headers = {"User-Agent": "gbfs-sampler/0.1"}
    if etag:
        headers["If-None-Match"] = etag
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=20) as r:
            return r.status, r.headers.get("ETag"), r.read()
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return 304, etag, None
        raise


def save(path, body):
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(gzip.compress(body, 6))
    tmp.replace(path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--interval", type=float, default=20)
    ap.add_argument("--out", type=Path, default=Path("data/step0"))
    a = ap.parse_args()
    for d in ("status", "info"):
        (a.out / d).mkdir(parents=True, exist_ok=True)
    log_path = a.out / "polls.csv"
    new = not log_path.exists()
    end = time.time() + a.hours * 3600
    urls, etag, next_info = None, None, 0
    with open(log_path, "a", newline="", encoding="utf-8") as f:
        log = csv.writer(f)
        if new:
            log.writerow(["polled_at", "http_status", "last_updated", "latency_ms", "error"])
        while time.time() < end:
            t = time.time()
            row = [round(t, 3), "", "", "", ""]
            try:
                if urls is None:
                    feeds = json.loads(fetch(DISCOVERY)[2])["data"]["en"]["feeds"]
                    urls = {x["name"]: x["url"] for x in feeds}
                t0 = time.time()
                code, new_etag, body = fetch(urls["station_status"], etag)
                row[1], row[3] = code, round((time.time() - t0) * 1000)
                if body:
                    row[2] = json.loads(body)["last_updated"]
                    save(a.out / "status" / f"{int(t)}.json.gz", body)
                    etag = new_etag  # only after a good save, so failures are retried
                if t >= next_info:
                    save(a.out / "info" / f"{int(t)}.json.gz", fetch(urls["station_information"])[2])
                    next_info = t + 3600
            except Exception as e:  # keep sampling through network blips, but record them
                row[4] = f"{type(e).__name__}: {e}"
            log.writerow(row)
            f.flush()
            time.sleep(max(0, min(t + a.interval, end) - time.time()))


if __name__ == "__main__":
    main()
