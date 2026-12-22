"""python -m lab up | seed | status | env | down | destroy

up       start the infrastructure and StreamHub, create the read-only accounts, load the seed data
seed     reload the seed data
status   show what is running
env      print the read-only connection settings for the agent
down     stop everything, keep the data
destroy  stop everything and delete the lab's own volumes
"""

import fcntl
import os
import subprocess
import sys
import time

import httpx
import pymysql

from lab import seed, services
from lab.config import (
    AGENT_ENV,
    COMPOSE_FILE,
    LOCK_FILE,
    MYSQL_PORT,
    PROJECT,
    ROOT,
    SERVICE_PORTS,
    STATE,
    STREAMHUB,
)
from rootcause.resources import INVENTORY


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout.strip()


def compose(*args: str) -> None:
    env = os.environ | {"ROOTX_CHECKOUT": str(ROOT)}
    subprocess.run(["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE), *args], env=env, check=True)


def check_owner() -> None:
    """The project name is shared by every checkout on this Docker, so look whose volumes these are."""
    listing = docker(
        "volume",
        "ls",
        "--filter",
        f"label=com.docker.compose.project={PROJECT}",
        "--format",
        '{{.Name}}\t{{.Label "rootx.checkout"}}',
    )
    for line in listing.splitlines():
        name, _, owner = line.partition("\t")
        if owner != str(ROOT):
            raise SystemExit(f"volume {name} belongs to {owner or 'an unknown checkout'}, not to {ROOT}")


def check_running() -> None:
    """The lab's own containers hold the lab's ports, so nothing else can be behind them."""
    listing = docker(
        "ps",
        "--filter",
        f"label=com.docker.compose.project={PROJECT}",
        "--format",
        '{{.Label "com.docker.compose.service"}}',
    )
    if missing := {"mysql", "redis-cluster", "kafka"} - set(listing.split()):
        raise SystemExit(f"the lab is not running: {', '.join(sorted(missing))}")


def build_streamhub() -> None:
    if not STREAMHUB.exists():
        subprocess.run(
            ["git", "clone", "https://github.com/cqftx001/StreamHub.git", str(STREAMHUB)], check=True
        )
        subprocess.run(["git", "-C", str(STREAMHUB), "checkout", INVENTORY.commit], check=True)
    head = subprocess.run(
        ["git", "-C", str(STREAMHUB), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    if head != INVENTORY.commit:
        raise SystemExit(f"{STREAMHUB} is at {head}, the lab needs {INVENTORY.commit}")
    if not all(services.jar(name).exists() for name in SERVICE_PORTS):
        subprocess.run(
            ["mvn", "-B", "-q", "-DskipTests", "-pl", "streamhub-api,streamhub-worker", "-am", "package"],
            cwd=STREAMHUB,
            env=os.environ | {"JAVA_HOME": services.java_home()},
            check=True,
        )


def create_accounts() -> None:
    sql = (COMPOSE_FILE.parent / "accounts.sql").read_text(encoding="utf-8")
    root = pymysql.connect(host="127.0.0.1", port=MYSQL_PORT, user="root", password="root")
    with root, root.cursor() as cursor:
        for statement in sql.split("\n//\n"):
            cursor.execute(statement)


def up() -> None:
    build_streamhub()
    compose("up", "-d", "--wait")
    services.start("api")  # first: it runs Flyway and declares the Kafka topics
    services.start("worker")
    create_accounts()
    load_seed()
    wait_for_metrics()
    status()


def load_seed() -> None:
    check_running()
    seed.seed()


def wait_for_metrics(timeout: float = 60) -> None:
    """A rate needs two scrapes. Before that a healthy lab would look like a monitoring gap."""
    ready = (
        'sum(delta(kafka_consumergroup_current_offset{consumergroup="streamhub-feed-fanout"}[30s]))'
        ' and sum(delta(kafka_topic_partition_current_offset{topic="video.published"}[30s]))'
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = httpx.get(f"{AGENT_ENV['ROOTCAUSE_PROMETHEUS_URL']}/api/v1/query", params={"query": ready})
        if response.json()["data"]["result"]:
            return
        time.sleep(1)
    raise SystemExit("Prometheus did not collect the consumer metrics in time")


def status() -> None:
    compose("ps", "--format", "table {{.Service}}\t{{.Status}}")
    for name in SERVICE_PORTS:
        print(f"{name}: pid={services.owned_pid(name)} healthy={services.healthy(name)}")


def env() -> None:
    for key, value in AGENT_ENV.items():
        print(f"export {key}={value}")


def down(*args: str) -> None:
    failures = []
    for step in (
        lambda: services.stop("worker"),
        lambda: services.stop("api"),
        lambda: compose("down", *args),
    ):
        try:
            step()
        except (SystemExit, subprocess.CalledProcessError) as error:  # still clean up the rest
            failures.append(str(error))
    if failures:
        raise SystemExit("\n".join(failures))


COMMANDS = {
    "up": up,
    "seed": load_seed,
    "status": status,
    "env": env,
    "down": down,
    "destroy": lambda: down("--volumes"),
}

READ_ONLY = {"status", "env"}


def main(argv: list[str]) -> None:
    if len(argv) != 1 or argv[0] not in COMMANDS:
        raise SystemExit(__doc__)
    if argv[0] in READ_ONLY:
        return COMMANDS[argv[0]]()
    STATE.mkdir(exist_ok=True)
    with LOCK_FILE.open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("another lab command is running") from None
        check_owner()
        COMMANDS[argv[0]]()


if __name__ == "__main__":
    main(sys.argv[1:])
