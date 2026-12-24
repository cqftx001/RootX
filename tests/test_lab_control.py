"""The lab may only touch its own processes, volumes and data. No Docker needed."""

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

import lab.__main__ as control
from lab import services
from lab.config import ROOT


@pytest.fixture
def state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(services, "STATE", tmp_path)
    monkeypatch.setattr(control, "STATE", tmp_path)
    monkeypatch.setattr(control, "LOCK_FILE", tmp_path / "lock")
    return tmp_path


def record(state: Path, pid: int, identity: str) -> None:
    (state / "api.json").write_text(json.dumps({"pid": pid, "identity": identity}))


def test_a_reused_pid_is_never_signalled(state: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mine = services.process_identity(os.getpid())
    record(state, os.getpid(), mine)
    assert services.owned_pid("api") == os.getpid()

    monkeypatch.setattr(os, "kill", lambda *_: pytest.fail("signalled a foreign process"))
    record(state, os.getpid(), f"Mon Jan  1 00:00:00 2001 java -jar {services.jar('api')}")
    assert services.owned_pid("api") is None
    services.stop("api", lambda: pytest.fail("there was nothing to stop"))
    assert not (state / "api.json").exists()


def test_the_identity_of_a_process_does_not_depend_on_the_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    names = set()
    for zone in ("UTC", "America/Los_Angeles"):
        monkeypatch.setenv("TZ", zone)
        names.add(services.process_identity(os.getpid()))
    assert len(names) == 1 and names != {""}


def test_a_process_that_is_already_gone_counts_as_stopped(
    state: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ended = subprocess.Popen(["true"])
    ended.wait()
    record(state, ended.pid, services.process_identity(ended.pid))  # ended before it was recorded
    assert services.owned_pid("api") is None

    record(state, ended.pid, "running")
    answers = iter(["running", ""])
    monkeypatch.setattr(services, "process_identity", lambda _: next(answers, ""))
    services.stop("api")  # ended between the check and the signal
    assert not (state / "api.json").exists()


def test_a_running_but_unready_service_is_waited_for(state: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record(state, os.getpid(), services.process_identity(os.getpid()))
    answers = iter([False, False, True])
    monkeypatch.setattr(services, "healthy", lambda _: next(answers))
    monkeypatch.setattr(services, "_launch", lambda _: pytest.fail("started a second process"))
    monkeypatch.setattr(services.time, "sleep", lambda _: None)
    services.start("api")
    assert next(answers, None) is None


def test_a_foreign_process_on_the_port_stops_the_start(state: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(services, "healthy", lambda _: True)
    with pytest.raises(SystemExit, match="did not start"):
        services.start("api")


def test_services_ignore_the_settings_of_the_shell(state: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    started: dict[str, Any] = {}

    class Process:
        pid = os.getpid()

        def __init__(self, _: list[str], env: dict[str, str], **__: Any) -> None:
            started.update(env)

    monkeypatch.setenv("SPRING_DATASOURCE_URL", "jdbc:mysql://shared/streamhub")
    monkeypatch.setenv("JAVA_TOOL_OPTIONS", "-Dspring.datasource.url=jdbc:mysql://shared/streamhub")
    monkeypatch.setattr(services, "java_home", lambda: "/java")
    monkeypatch.setattr(services, "process_identity", lambda _: "java")
    monkeypatch.setattr(services.subprocess, "Popen", Process)
    services._launch("api")
    assert "shared" not in " ".join(started.values())
    assert (started["MYSQL_HOST"], started["MYSQL_PORT"]) == ("127.0.0.1", str(services.MYSQL_PORT))


@pytest.mark.parametrize("command", ["up", "seed", "experiment", "down", "destroy"])
@pytest.mark.parametrize("owner", ["/somewhere/else", ""])
def test_volumes_of_another_checkout_are_left_alone(
    state: Path, monkeypatch: pytest.MonkeyPatch, command: str, owner: str
) -> None:
    monkeypatch.setattr(control, "docker", lambda *_: f"rootx-lab_mysql-data\t{owner}")
    monkeypatch.setitem(control.COMMANDS, command, lambda: pytest.fail("ran on a foreign lab"))
    with pytest.raises(SystemExit, match="belongs to"):
        control.main([command])


def test_own_volumes_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control, "docker", lambda *_: f"rootx-lab_mysql-data\t{ROOT}\nrootx-lab_x\t{ROOT}")
    control.check_owner()


def test_changes_need_the_labs_own_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        control, "docker", lambda what, *_: "" if what == "volume" else "kafka 1\nredis-cluster 2"
    )
    monkeypatch.setattr(control.seed, "seed", lambda: pytest.fail("wrote to an unknown database"))
    monkeypatch.setattr(
        control.experiment.Run, "execute", lambda _: pytest.fail("injected into an unknown lab")
    )
    for command in (control.load_seed, lambda: control.run_experiment("worker_down")):
        with pytest.raises(SystemExit, match="not running: mysql"):
            command()


def test_another_mysql_on_the_labs_port_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    class Elsewhere:
        """Connection and cursor of a server that is not the container Docker listed."""

        def __enter__(self) -> "Elsewhere":
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def cursor(self) -> "Elsewhere":
            return self

        def execute(self, _: str) -> None:
            pass

        def fetchone(self) -> tuple[str]:
            return ("another-host",)

    monkeypatch.setattr(control, "docker", lambda *_: "mysql abc\nkafka 1\nredis-cluster 2")
    monkeypatch.setattr(control.probe, "root_connection", Elsewhere)
    with pytest.raises(SystemExit, match="served by another-host"):
        control.check_running()


def test_one_failed_step_does_not_stop_the_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    done: list[Any] = []

    def stop(name: str) -> None:
        done.append(name)
        if name == "worker":
            raise SystemExit("worker did not stop")

    def compose(*args: str) -> None:
        done.append(args)
        raise subprocess.CalledProcessError(1, "docker")

    monkeypatch.setattr(services, "stop", stop)
    monkeypatch.setattr(control, "compose", compose)
    with pytest.raises(SystemExit, match=r"worker did not stop\n.*docker"):
        control.down("--volumes")
    assert done == ["transcoder", "worker", "api", "shipper", ("down", "--remove-orphans", "--volumes")]


def test_commands_do_not_overlap(state: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(control, "docker", lambda *_: "")

    def nested() -> None:
        with pytest.raises(SystemExit, match="another lab command"):
            control.main(["down"])

    monkeypatch.setitem(control.COMMANDS, "seed", nested)
    control.main(["seed"])
