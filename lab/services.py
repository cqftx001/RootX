"""Starts and stops the StreamHub jars of the lab, and only those."""

import os
import signal
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

from lab.config import KAFKA_BOOTSTRAP, MYSQL_PORT, REDIS_PORTS, SERVICE_PORTS, STATE, STREAMHUB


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


def owned_pid(name: str) -> int | None:
    """Pid of the process this lab started, or None if it is gone or the pid was reused."""
    file = STATE / f"{name}.pid"
    if not file.exists():
        return None
    pid = int(file.read_text())
    command = subprocess.run(
        ["ps", "-ww", "-o", "command=", "-p", str(pid)], capture_output=True, text=True, check=False
    ).stdout
    return pid if str(jar(name)) in command else None


def healthy(name: str) -> bool:
    url = f"http://127.0.0.1:{SERVICE_PORTS[name]}/actuator/health"
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            return response.status == 200
    except (urllib.error.URLError, OSError):
        return False


def start(name: str) -> None:
    if owned_pid(name):
        return
    if healthy(name):
        raise SystemExit(f"port {SERVICE_PORTS[name]} is used by a process the lab did not start")
    STATE.mkdir(exist_ok=True)
    env = os.environ | {
        "SERVER_PORT": str(SERVICE_PORTS[name]),
        "MYSQL_HOST": "127.0.0.1",
        "MYSQL_PORT": str(MYSQL_PORT),
        "KAFKA_BOOTSTRAP": KAFKA_BOOTSTRAP,
        "REDIS_CLUSTER_NODES": ",".join(f"127.0.0.1:{port}" for port in REDIS_PORTS),
        # The S3 client only needs values to be constructed; the lab has no object storage.
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "lab",
        "AWS_SECRET_ACCESS_KEY": "lab",
    }
    with (STATE / f"{name}.log").open("ab") as log:
        process = subprocess.Popen(
            [f"{java_home()}/bin/java", "-Xmx512m", "-jar", str(jar(name))],
            env=env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
    (STATE / f"{name}.pid").write_text(str(process.pid))
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if healthy(name):
            return
        if process.poll() is not None:
            break
        time.sleep(0.5)
    raise SystemExit(f"{name} did not become healthy, see {STATE / f'{name}.log'}")


def stop(name: str) -> None:
    pid = owned_pid(name)
    if pid:
        os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 30
        while owned_pid(name) and time.monotonic() < deadline:
            time.sleep(0.2)
        if owned_pid(name):
            raise SystemExit(f"{name} (pid {pid}) did not stop")
    (STATE / f"{name}.pid").unlink(missing_ok=True)
