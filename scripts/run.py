"""One entry point for every local task. Works from any Python 3.10+: it uses .venv itself.

usage: python scripts/run.py setup | up | start | stop | status | dbt <args> | docs | test | dashboard | down
"""
import os
import secrets
import signal
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from citibike.config import DATA, LOGS, load_env  # noqa: E402  (standard library only)

WINDOWS = os.name == "nt"
VENV_BIN = ROOT / ".venv" / ("Scripts" if WINDOWS else "bin")
PYTHON = str(VENV_BIN / ("python.exe" if WINDOWS else "python"))
SERVICES = ("consumer", "poller")


def run(*cmd, cwd=ROOT, check=True):
    print("$", " ".join(map(str, cmd)), flush=True)
    return subprocess.run([str(c) for c in cmd], cwd=cwd, check=check).returncode


def setup():
    if not Path(PYTHON).exists():
        run(sys.executable, "-m", "venv", ".venv")
    run(PYTHON, "-m", "pip", "install", "--disable-pip-version-check", "-q", "-r", "requirements.txt")
    env = ROOT / ".env"
    if not env.exists():
        text = (ROOT / ".env.example").read_text(encoding="utf-8")
        env.write_text(text.replace("change-me", secrets.token_hex(16)), encoding="utf-8")
        print("created .env with a random database password")


def alive(pid: int) -> bool:
    if WINDOWS:  # os.kill(pid, 0) would send Ctrl+C on Windows, so ask the OS instead
        import ctypes
        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        code = ctypes.c_ulong()
        ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        ctypes.windll.kernel32.CloseHandle(handle)
        return code.value == 259
    try:
        os.kill(pid, 0)
        return Path(f"/proc/{pid}/status").read_text().find("State:\tZ") < 0
    except OSError:
        return False


def pid_of(name: str):
    try:
        pid = int((DATA / f"{name}.pid").read_text())
    except (OSError, ValueError):
        return None
    return pid if alive(pid) else None


def start_service(name: str):
    if pid_of(name):
        print(f"{name} already running")
        return
    LOGS.mkdir(exist_ok=True)
    DATA.mkdir(exist_ok=True)
    log = (LOGS / f"{name}.log").open("a")
    options = dict(cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    command = [PYTHON, "-m", f"citibike.{name}"]
    if WINDOWS:
        flags = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW
        try:  # also leave the editor's process group, so closing VS Code does not stop the pipeline
            subprocess.Popen(command, creationflags=flags | 0x01000000, **options)
        except OSError:
            subprocess.Popen(command, creationflags=flags, **options)
    else:
        subprocess.Popen(command, start_new_session=True, **options)
    print(f"started {name}, log: logs/{name}.log")


def stop_service(name: str):
    pid = pid_of(name)
    if pid:
        os.kill(pid, signal.SIGTERM)
        print(f"stopped {name}")


def dbt(*args, check=True):
    load_env()
    exe = VENV_BIN / ("dbt.exe" if WINDOWS else "dbt")
    return run(exe, *args, "--profiles-dir", ".", cwd=ROOT / "dbt", check=check)


def status():
    for name in SERVICES:
        print(f"{name}: {'running' if pid_of(name) else 'STOPPED'}")
    run(PYTHON, "scripts/measure.py", "--counts", check=False)


def main():
    command, rest = (sys.argv[1] if len(sys.argv) > 1 else "status"), sys.argv[2:]
    if command == "setup":
        setup()
    elif command == "up":
        run("docker", "compose", "up", "-d", "--build", "--wait")
    elif command == "down":
        run("docker", "compose", "down")
    elif command == "start":
        for name in SERVICES:
            start_service(name)
    elif command == "stop":
        for name in SERVICES:
            stop_service(name)
    elif command == "status":
        status()
    elif command == "dbt":
        dbt(*rest)
    elif command == "docs":  # builds the docs site with the lineage graph, then serves it
        dbt("docs", "generate")
        dbt("docs", "serve", "--port", "8081")
    elif command == "test":
        load_env()
        run(PYTHON, "-m", "pytest", "-q")
    elif command == "dashboard":
        load_env()
        run(PYTHON, "-m", "streamlit", "run", "dashboard/app.py", "--server.address", "127.0.0.1",
            "--browser.gatherUsageStats", "false")
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
