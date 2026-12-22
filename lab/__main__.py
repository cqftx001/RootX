"""python -m lab up | seed | status | env | down | destroy

up       start the infrastructure and StreamHub, create the read-only accounts, load the seed data
seed     reload the seed data
status   show what is running
env      print the read-only connection settings for the agent
down     stop everything, keep the data
destroy  stop everything and delete the lab's own volumes
"""

import os
import subprocess
import sys
import time

import httpx
import pymysql

from lab import seed, services
from lab.config import AGENT_ENV, COMPOSE_FILE, MYSQL_PORT, PROJECT, SERVICE_PORTS, STREAMHUB
from rootcause.resources import INVENTORY


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE), *args], check=True)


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
    statements = "\n".join(line for line in sql.splitlines() if not line.startswith("--")).split(";")
    root = pymysql.connect(host="127.0.0.1", port=MYSQL_PORT, user="root", password="root")
    with root, root.cursor() as cursor:
        for statement in filter(str.strip, statements):
            cursor.execute(statement)


def up() -> None:
    build_streamhub()
    compose("up", "-d", "--wait")
    services.start("api")  # first: it runs Flyway and declares the Kafka topics
    services.start("worker")
    create_accounts()
    seed.seed()
    wait_for_metrics()
    status()


def wait_for_metrics(timeout: float = 60) -> None:
    """A rate needs two scrapes. Before that a healthy lab would look like a monitoring gap."""
    ready = (
        'sum(rate(kafka_consumergroup_current_offset{consumergroup="streamhub-feed-fanout"}[30s]))'
        ' and sum(rate(kafka_topic_partition_current_offset{topic="video.published"}[30s]))'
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
    for name in ("worker", "api"):
        services.stop(name)
    compose("down", *args)


COMMANDS = {
    "up": up,
    "seed": seed.seed,
    "status": status,
    "env": env,
    "down": down,
    "destroy": lambda: down("--volumes"),
}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in COMMANDS:
        raise SystemExit(__doc__)
    COMMANDS[sys.argv[1]]()
