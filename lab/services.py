"""Starts and stops the StreamHub jars of the lab, and only those."""

import contextlib
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path

from lab.config import (
    KAFKA_BOOTSTRAP,
    LOGS,
    MYSQL_PORT,
    REDIS_PASSWORD,
    REDIS_PORTS,
    ROOT,
    SERVICE_PORTS,
    STATE,
    STREAMHUB,
)

SHIPPER = "shipper"


def java_home() -> str:
    """StreamHub is built for Java 21; the machine's default may be newer."""
    if home := os.environ.get("STREAMHUB_JAVA_HOME"):
        return home
    if Path("/usr/libexec/java_home").exists():
        command = ["/usr/libexec/java_home", "-v", "21"]
        return subprocess.run(command, capture_output=True, text=True, check=True).stdout.strip()
    return os.environ["JAVA_HOME"]


def jar(name: str) -> Path:
    return STREAMHUB / f"streamhub-{name}" / "target" / f"streamhub-{name}-0.1.0-SNAPSHOT.jar"


def process_identity(pid: int) -> str:
    """Start time in UTC and full command line, or "" when there is no such process."""
    command = ["ps", "-ww", "-o", "lstart=,command=", "-p", str(pid)]
    env = os.environ | {"TZ": "UTC", "LC_ALL": "C"}  # the same text in every shell
    return subprocess.run(command, capture_output=True, text=True, check=False, env=env).stdout.strip()


def owned_pid(name: str) -> int | None:
    """Pid of the process this lab started, or None if it is gone or the pid now belongs to another one."""
    file = STATE / f"{name}.json"
    if not file.exists():
        return None
    record = json.loads(file.read_text())
    current = process_identity(record["pid"])
    return record["pid"] if current and current == record["identity"] else None


def healthy(name: str) -> bool:
    url = f"http://127.0.0.1:{SERVICE_PORTS[name]}/actuator/health"
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.status == 200
    except (urllib.error.URLError, OSError):
        return False


def start(name: str) -> None:
    pid = owned_pid(name)
    if pid is None:
        if healthy(name):
            raise SystemExit(f"port {SERVICE_PORTS[name]} is used by a process the lab did not start")
        pid = _launch(name)
    # Also for a process of an earlier, interrupted start: running is not the same as ready.
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if owned_pid(name) is None:
            break
        if healthy(name):
            return
        time.sleep(0.5)
    raise SystemExit(f"{name} (pid {pid}) did not become healthy, see {STATE / f'{name}.log'}")


def _launch(name: str) -> int:
    command = [f"{java_home()}/bin/java", "-Xmx512m", "-jar", str(jar(name))]
    # Not the whole environment: Spring reads SPRING_DATASOURCE_URL and the like from it, and those would
    # win over the addresses below.
    env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "LANG") if key in os.environ} | {
        "SERVER_ADDRESS": "127.0.0.1",
        "SERVER_PORT": str(SERVICE_PORTS[name]),
        "MYSQL_HOST": "127.0.0.1",
        "MYSQL_PORT": str(MYSQL_PORT),
        "KAFKA_BOOTSTRAP": KAFKA_BOOTSTRAP,
        "REDIS_CLUSTER_NODES": ",".join(f"127.0.0.1:{port}" for port in REDIS_PORTS),
        "SPRING_DATA_REDIS_PASSWORD": REDIS_PASSWORD,
        "LOGGING_FILE_NAME": str(LOGS / f"streamhub-{name}.json"),  # without it StreamHub writes none
        # The S3 client only needs values to be constructed; the lab has no object storage.
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "lab",
        "AWS_SECRET_ACCESS_KEY": "lab",
    }
    return _spawn(name, command, env)


def start_shipper() -> None:
    if owned_pid(SHIPPER) is None:
        _spawn(SHIPPER, [sys.executable, "-m", "lab.shipper"], os.environ | {"PYTHONPATH": str(ROOT)})


def _spawn(name: str, command: list[str], env: dict[str, str]) -> int:
    with (STATE / f"{name}.log").open("ab") as log:
        process = subprocess.Popen(command, env=env, stdout=log, stderr=log, start_new_session=True)
    record = {"pid": process.pid, "identity": process_identity(process.pid)}
    (STATE / f"{name}.json").write_text(json.dumps(record))
    return process.pid


def stop(name: str, begins: Callable[[], None] = lambda: None) -> None:
    """``begins`` is told right before the signal, and not at all if there is nothing to stop."""
    pid = owned_pid(name)
    if pid:
        begins()
        with contextlib.suppress(ProcessLookupError):  # it ended by itself just now
            os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 30
        while owned_pid(name) and time.monotonic() < deadline:
            time.sleep(0.2)
        if owned_pid(name):
            raise SystemExit(f"{name} (pid {pid}) did not stop")
    (STATE / f"{name}.json").unlink(missing_ok=True)
