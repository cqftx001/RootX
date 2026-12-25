"""python -m lab up | db | seed | status | env | experiment | runs | down | destroy

up       start the infrastructure and StreamHub, create the read-only accounts, load the seed data
db       start only the agent's own database, for pytest -m db
seed     reload the seed data
status   show what is running
env      print the read-only connection settings for the agent
experiment <scenario> [name=value ...]
         missing_index, worker_down, publish_surge, index_then_worker, pull_relation_gap, no_fault or
         pull_author; see lab/experiment.py
runs     count all experiments by outcome
down     stop everything, keep the data
destroy  stop everything and delete the lab's own volumes
"""

import contextlib
import fcntl
import os
import shlex
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from functools import partial

import httpx
import pymysql

from lab import experiment, probe, seed, services
from lab.config import (
    AGENT_ENV,
    COMPOSE_FILE,
    LOCK_FILE,
    LOGS,
    MYSQL_PORT,
    PROJECT,
    ROOT,
    SERVICE_ENV,
    SERVICE_PORTS,
    STATE,
    STREAMHUB,
)
from rootcause.contracts.base import TimeWindow
from rootcause.resources import INVENTORY
from rootcause.tools.errors import ToolFailure
from rootcause.tools.live import LiveBackend, promql
from rootcause.tools.models import LogArgs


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
        '{{.Label "com.docker.compose.service"}} {{.ID}}',
    )
    containers = dict(line.split() for line in listing.splitlines())
    if missing := {"mysql", "redis-cluster", "kafka"} - set(containers):
        raise SystemExit(f"the lab is not running: {', '.join(sorted(missing))}")
    # The Docker CLI may point at another machine. What answers on our port has to be that container.
    with probe.root_connection() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT @@hostname")
        if (host := cursor.fetchone()[0]) != containers["mysql"]:
            raise SystemExit(f"port {MYSQL_PORT} is served by {host}, not by the lab's MySQL")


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
        # Its jars are stale, and Flyway refuses a database that was set up by other migration files.
        raise SystemExit(
            f"{STREAMHUB} is at {head}, the lab needs {INVENTORY.commit}:"
            " run destroy, delete that directory, then run up"
        )
    built = STATE / "built-commit"  # jars of another commit would be used without a word
    known = built.read_text(encoding="utf-8") if built.exists() else ""
    if known != head or not all(services.jar(name).exists() for name in SERVICE_PORTS):
        built.unlink(missing_ok=True)  # a build that fails halfway leaves some jars behind
        for name in SERVICE_PORTS:  # a running service must not lose its jar
            services.stop(name)
        subprocess.run(
            [
                "mvn",
                "-B",
                "-q",
                "-DskipTests",
                "-pl",
                "streamhub-api,streamhub-worker,streamhub-transcoder",
                "-am",
                "clean",
                "package",
            ],
            cwd=STREAMHUB,
            env=os.environ | {"JAVA_HOME": services.java_home()},
            check=True,
        )
        built.write_text(head, encoding="utf-8")


def create_accounts() -> None:
    sql = (COMPOSE_FILE.parent / "accounts.sql").read_text(encoding="utf-8")
    root = pymysql.connect(host="127.0.0.1", port=MYSQL_PORT, user="root", password="root")
    with root, root.cursor() as cursor:
        for statement in sql.split("\n//\n"):
            cursor.execute(statement)


def up() -> None:
    build_streamhub()
    LOGS.mkdir(exist_ok=True)
    compose("up", "-d", "--wait")
    guard()  # the first write is the schema, by the api
    for name in SERVICE_PORTS:  # the api first: it runs Flyway and declares the Kafka topics
        services.start(name)
    services.start_shipper()
    create_accounts()
    experiment.recover_leftover(guard)
    seed.seed()
    wait_for_metrics()
    wait_for_logs()
    status()


def database() -> None:
    compose("up", "-d", "--wait", "agent-db")


def guard() -> None:
    """Before anything is changed: these are this checkout's volumes, behind this lab's ports."""
    check_owner()
    check_running()


def load_seed() -> None:
    guard()
    experiment.recover_leftover(guard)
    seed.seed()


def run_experiment(scenario: str = "", *arguments: str) -> None:
    if scenario not in experiment.SCENARIOS:
        raise SystemExit(f"choose one of {', '.join(experiment.SCENARIOS)}")
    try:
        run = experiment.Run(scenario, experiment.Params.parse(list(arguments)), guard)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    guard()
    experiment.recover_leftover(guard)
    truth = run.execute()
    experiment.show(truth)
    if truth["validity"] == "environment_failure":
        raise SystemExit(1)


def wait_for_metrics(timeout: float = 60) -> None:
    """A rate needs two scrapes. Before that a healthy lab would look like a monitoring gap.

    Asks for the agent's own expressions, as of one default step ago: a range query ends up to that much
    before the end of its window.
    """
    missing = [("produce_rate", probe.TOPIC), ("consume_rate", probe.GROUP), ("group_lag", probe.GROUP)]
    url = f"{AGENT_ENV['ROOTCAUSE_PROMETHEUS_URL']}/api/v1/query"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        metric, target = missing[0]
        params = {"query": promql(metric, target), "time": time.time() - 15}
        if httpx.get(url, params=params).json()["data"]["result"]:
            missing.pop(0)
            if not missing:
                return
        else:
            time.sleep(1)
    raise SystemExit("Prometheus did not collect the consumer metrics in time")


def wait_for_logs(timeout: float = 60) -> None:
    """The agent's own question: whether the lines up to this moment have been collected."""
    end = datetime.now(UTC)
    window = TimeWindow(start=end - timedelta(seconds=5), end=end)
    backend = LiveBackend(experiment.agent_settings())
    missing = [LogArgs(service=service, window=window) for service in sorted(INVENTORY.services)]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with contextlib.suppress(ToolFailure):
            if backend.run("loki_query_range", missing[0], 5).complete:
                missing.pop(0)
                if not missing:
                    return
                continue
        time.sleep(0.5)
    raise SystemExit(f"Loki did not get the logs in time, see {STATE / 'shipper.log'}")


def status() -> None:
    compose("ps", "--format", "table {{.Service}}\t{{.Status}}")
    for name in SERVICE_PORTS:
        print(f"{name}: pid={services.owned_pid(name)} healthy={services.healthy(name)}")
    print(f"{services.SHIPPER}: pid={services.owned_pid(services.SHIPPER)}")


def env() -> None:
    """During an experiment this is how an agent gets to the fault. Afterwards there must be none left."""
    if experiment.quarantine_file().exists():
        raise SystemExit("the lab is quarantined; run destroy and up")
    if experiment.active_file().exists() and not experiment.observable():
        raise SystemExit("an experiment left its fault behind, or is undoing it; if none runs, use seed")
    for key, value in (AGENT_ENV | SERVICE_ENV).items():
        print(f"export {key}={shlex.quote(value)}")


def down(*args: str) -> None:
    failures = []
    stops = [partial(services.stop, name) for name in (*reversed(SERVICE_PORTS), services.SHIPPER)]
    for step in (*stops, partial(compose, "down", "--remove-orphans", *args)):
        try:
            step()
        except (SystemExit, subprocess.CalledProcessError) as error:  # still clean up the rest
            failures.append(str(error))
    if failures:
        raise SystemExit("\n".join(failures))


def destroy() -> None:
    down("--volumes")
    for file in (experiment.active_file(), experiment.quarantine_file()):  # the faulty data is gone
        file.unlink(missing_ok=True)


COMMANDS = {
    "up": up,
    "db": database,
    "seed": load_seed,
    "status": status,
    "env": env,
    "down": down,
    "destroy": destroy,
    "experiment": run_experiment,
    "runs": experiment.report,
}

READ_ONLY = {"status", "env", "runs"}


def main(argv: list[str]) -> None:
    if not argv or argv[0] not in COMMANDS or (len(argv) > 1 and argv[0] != "experiment"):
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
        COMMANDS[argv[0]](*argv[1:])


if __name__ == "__main__":
    main(sys.argv[1:])
