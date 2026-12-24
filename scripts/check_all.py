"""Press Run on this file: it sets everything up, starts the pipeline, tests it and writes a report
to logs/check_report.txt. Safe to run again."""
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import run as tasks  # noqa: E402

REPORT = ROOT / "logs" / "check_report.txt"
results = []


def say(text):
    line = f"{datetime.now():%H:%M:%S} {text}"
    print(line, flush=True)
    with REPORT.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")


def step(name, *command, cwd=ROOT, timeout=1800):
    say(f"--- {name}")
    started = time.time()
    try:
        done = subprocess.run([str(c) for c in command], cwd=cwd, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=timeout)
        ok, output = done.returncode == 0, (done.stdout or "") + (done.stderr or "")
    except (OSError, subprocess.TimeoutExpired) as error:
        ok, output = False, repr(error)
    say("\n".join(output.strip().splitlines()[-25:]))
    say(f"{'PASS' if ok else 'FAIL'} {name} ({time.time() - started:.0f}s)")
    results.append((name, ok))
    return ok


def main():
    REPORT.parent.mkdir(exist_ok=True)
    REPORT.write_text("", encoding="utf-8")
    me = [sys.executable, ROOT / "scripts" / "run.py"]
    ready = (step("setup virtual environment", *me, "setup")
             and step("docker is running", "docker", "info", "--format", "{{.ServerVersion}}", timeout=60)
             and step("docker compose up", *me, "up", timeout=2400))
    if ready:
        step("start poller and consumer", *me, "start", timeout=120)
        say("waiting 200s for a few snapshots to arrive")
        time.sleep(200)
        step("pipeline status", *me, "status", timeout=120)
        dbt = tasks.VENV_BIN / ("dbt.exe" if tasks.WINDOWS else "dbt")
        tasks.load_env()
        step("dbt build", dbt, "build", "--profiles-dir", ".", cwd=ROOT / "dbt")
        step("dbt docs", dbt, "docs", "generate", "--profiles-dir", ".", cwd=ROOT / "dbt")
        step("source freshness", dbt, "source", "freshness", "--profiles-dir", ".", cwd=ROOT / "dbt")
        step("pytest", tasks.PYTHON, "-m", "pytest", "-q")
        step("airflow import errors", "docker", "compose", "exec", "-T", "airflow",
             "airflow", "dags", "list-import-errors", timeout=180)
        step("airflow dags", "docker", "compose", "exec", "-T", "airflow", "airflow", "dags", "list", timeout=180)
    for name, ok in results:
        say(f"SUMMARY {'PASS' if ok else 'FAIL'} {name}")
    say("DONE")


if __name__ == "__main__":
    main()
