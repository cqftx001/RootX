"""How an experiment is judged, undone and counted. No Docker needed."""

import json
import os
import signal
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

import lab.__main__ as control
from lab import experiment, normal
from lab.experiment import EnvironmentFailure, Params
from lab.faults import Fault, MissingIndex, NotConfirmed, PublishSurge, WorkerDown
from lab.probe import Reading
from lab.stages import Stage, judge, summarize
from lab.traffic import Publication, Read
from rootcause.resources import INVENTORY


def nothing() -> None:
    pass


def stage(**changes: Any) -> Stage:
    healthy = Stage(
        name="symptom",
        start=0,
        end=60,
        produce_rate=5,
        consume_rate=5,
        min_members=1,
        max_members=1,
        lag_at_end=0,
        published=300,
        rejected=0,
        tracked=300,
        undelivered=0,
        delay_p50=0.2,
        delay_p95=0.3,
        delay_max=0.4,
        reads=300,
        failed_reads=0,
        read_p95_ms=40,
        follower_queries=1200,
        query_ms=1,
        rows_per_query=500,
    )
    return replace(healthy, **changes)


BASELINE = stage(name="baseline")
SYMPTOMS = {
    MissingIndex(): stage(delay_p95=30, consume_rate=2, rows_per_query=400_000),
    WorkerDown(): stage(delay_p95=57, consume_rate=0, min_members=0, max_members=0, rows_per_query=None),
    PublishSurge(50): stage(delay_p95=25, produce_rate=50, consume_rate=25),
}


# ---- stages ----


def readings(*produced_consumed_members: tuple[int, int, int]) -> list[Reading]:
    return [Reading(10.0 * i, *values) for i, values in enumerate(produced_consumed_members)]


NO_QUERIES = {"calls": 0.0, "ms": 0.0, "rows": 0.0}


def test_undelivered_publications_count_with_the_time_they_have_waited() -> None:
    publications = [
        Publication(1, at=1, tracked=True, video="1", visible_at=1.5),
        Publication(1, at=2, tracked=True, video="2", visible_at=25),  # after the stage: not known then
        Publication(1, at=5, tracked=True, video="3"),
        Publication(1, at=6, tracked=False, video="4"),
        Publication(1, at=30, tracked=True, video="5"),  # belongs to the next stage
    ]
    result = summarize(
        "s", readings((0, 0, 1), (40, 10, 1), (60, 20, 0)), publications, [], (NO_QUERIES,) * 2
    )
    assert (result.tracked, result.undelivered) == (3, 2)
    assert result.delay_max == 18  # sent at 2, the stage ends at 20
    assert (result.produce_rate, result.consume_rate, result.lag_at_end) == (3, 1, 40)
    assert (result.min_members, result.max_members) == (0, 1)


def test_missing_measurements_stay_missing() -> None:
    result = summarize("s", readings((0, 0, 1), (0, 0, 1)), [], [], (NO_QUERIES,) * 2)
    assert (result.delay_p95, result.read_p95_ms, result.query_ms, result.rows_per_query) == (None,) * 4
    assert not result.healthy and not result.late


def test_rejected_and_failed_requests_are_not_healthy() -> None:
    rejected = Publication(1, at=1, tracked=True, rejected=True)
    delivered = Publication(1, at=1, tracked=True, video="1", visible_at=1.1)
    span = readings((0, 0, 1), (1, 1, 1))
    good = Read(at=1, ms=5, ok=True)
    assert summarize("s", span, [delivered], [good], (NO_QUERIES,) * 2).healthy
    assert not summarize("s", span, [delivered, rejected], [good], (NO_QUERIES,) * 2).healthy
    assert not summarize("s", span, [delivered], [replace(good, ok=False)], (NO_QUERIES,) * 2).healthy
    assert not summarize("s", span, [delivered], [], (NO_QUERIES,) * 2).healthy


# ---- verdicts ----


@pytest.mark.parametrize("fault", SYMPTOMS, ids=lambda fault: fault.type)
def test_a_fault_is_told_from_the_others(fault: Fault) -> None:
    for other, symptom in SYMPTOMS.items():
        validity, _ = judge(symptom, fault.signature(BASELINE, symptom))
        assert validity == ("effective" if other is fault else "indistinguishable"), other.type


def test_an_injection_without_impact_is_not_a_sample() -> None:
    # What a PULL author sees: the index is gone, but nobody reads the follower list.
    symptom = stage(follower_queries=0, rows_per_query=None)
    assert judge(symptom, MissingIndex().signature(BASELINE, symptom))[0] == "no_impact"


def test_a_run_without_a_fault_has_to_be_healthy() -> None:
    assert judge(stage(), None)[0] == "control"
    assert judge(stage(delay_p95=5), None)[0] == "environment_failure"
    assert judge(stage(delay_p95=None), None)[0] == "environment_failure"


@pytest.mark.parametrize("name", normal.EXPECTED)
def test_every_step_of_the_pull_path_is_required(name: str) -> None:
    assert normal.judge(normal.EXPECTED)[0] == "control"
    assert normal.judge(normal.EXPECTED | {name: None})[0] == "environment_failure"


def test_faults_use_registered_causes_and_targets() -> None:
    for fault in SYMPTOMS:
        assert INVENTORY.canonical_target(fault.type, fault.target) == fault.target


# ---- the run, with a fake fault ----


class FakeFault(Fault):
    type = "kafka.consumer_down"
    target = "streamhub-worker"

    def __init__(self) -> None:
        self.log: list[str] = []
        self.fail: dict[str, BaseException] = {}

    def _step(self, name: str) -> dict[str, Any]:
        self.log.append(name)
        if name in self.fail:
            raise self.fail[name]
        return {name: True}

    def inject(self, traffic: object) -> None:
        self._step("inject")

    def verify_injected(self) -> dict[str, Any]:
        return self._step("verify_injected")

    def recover(self) -> None:
        self._step("recover")

    def verify_recovered(self) -> dict[str, Any]:
        return self._step("verify_recovered")

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {"seen": True}


class FakeTraffic:
    publish_rate = 5.0

    def __init__(self, *_: object) -> None:
        pass

    def __enter__(self) -> "FakeTraffic":
        return self

    def __exit__(self, *_: object) -> None:
        pass


@pytest.fixture
def fault(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeFault:
    fake = FakeFault()
    monkeypatch.setattr(experiment, "STATE", tmp_path)
    monkeypatch.setitem(experiment.FAULTS, "worker_down", lambda _: fake)
    monkeypatch.setattr(experiment, "Traffic", FakeTraffic)
    monkeypatch.setattr(experiment, "Probe", lambda: None)
    monkeypatch.setattr(experiment, "check_ready", nothing)
    monkeypatch.setattr(experiment, "clear_change_log", nothing)
    monkeypatch.setattr(experiment.time, "sleep", lambda _: None)
    monkeypatch.setattr(experiment.Run, "_log_change", lambda *_: None)
    return fake


def run(
    monkeypatch: pytest.MonkeyPatch,
    stages: dict[str, Stage | Callable[[], Stage]],
    guard: Callable[[], None] = nothing,
) -> dict[str, Any]:
    def measure(self: experiment.Run, name: str, *_: object) -> Stage:
        result = stages[name]
        return result() if callable(result) else result

    monkeypatch.setattr(experiment.Run, "_stage", measure)
    monkeypatch.setattr(experiment.Run, "_drain", lambda *_: None)
    return experiment.Run("worker_down", Params(), guard).execute()


LATE = {"baseline": BASELINE, "symptom": stage(delay_p95=50), "recovered": BASELINE}
ALL_STEPS = ["inject", "verify_injected", "recover", "verify_recovered"]


def only_truth() -> dict[str, Any]:
    [file] = experiment.truth_dir().glob("*/truth.json")
    return json.loads(file.read_text(encoding="utf-8"))


def test_a_complete_run(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    truth = run(monkeypatch, LATE)
    assert fault.log == ALL_STEPS
    assert truth == only_truth()
    assert (truth["validity"], truth["expected_verdict_at_cutoff"]) == ("effective", "fault")
    assert truth["effective_causes"] == [{"type": fault.type, "target": fault.target}]
    assert truth["injected_factors"][0]["started_at"] <= truth["injected_factors"][0]["stopped_at"]
    assert not experiment.active_file().exists()


def test_no_impact_keeps_the_injection_but_names_no_cause(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    truth = run(monkeypatch, LATE | {"symptom": stage()})
    assert truth["validity"] == "no_impact" and truth["injected_factors"]
    assert truth["effective_causes"] == [] and truth["expected_verdict_at_cutoff"] is None


def test_nothing_is_injected_into_an_unhealthy_lab(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    truth = run(monkeypatch, LATE | {"baseline": stage(delay_p95=3)})
    assert fault.log == [] and truth["injected_factors"] == []
    assert truth["validity"] == "environment_failure"


def test_an_unconfirmed_injection_is_undone(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    fault.fail["verify_injected"] = NotConfirmed("still there")
    truth = run(monkeypatch, LATE)
    assert fault.log == ALL_STEPS
    assert (truth["validity"], truth["reason"]) == ("environment_failure", "still there")


@pytest.mark.parametrize("number", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_a_signal_during_the_symptom_undoes_the_fault(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch, number: int
) -> None:
    def interrupted() -> Stage:
        os.kill(os.getpid(), number)
        pytest.fail("the run went on")

    # A shell starts background jobs with SIGINT ignored; the test is about a run in the foreground.
    inherited = signal.signal(signal.SIGINT, signal.default_int_handler)
    before = signal.getsignal(signal.SIGTERM)
    try:
        with pytest.raises(KeyboardInterrupt):
            run(monkeypatch, LATE | {"symptom": interrupted})
    finally:
        signal.signal(signal.SIGINT, inherited)
    assert fault.log == ALL_STEPS
    assert only_truth()["validity"] == "environment_failure"
    assert not experiment.active_file().exists() and not experiment.quarantine_file().exists()
    assert signal.getsignal(signal.SIGTERM) is before


def test_a_failed_recovery_closes_the_lab(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    fault.fail["verify_recovered"] = NotConfirmed("still broken")
    truth = run(monkeypatch, LATE)
    assert truth["validity"] == "environment_failure"
    assert "still broken" in experiment.quarantine_file().read_text(encoding="utf-8")
    assert experiment.active_file().exists()  # a later command can still try


def test_a_quarantined_lab_refuses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(experiment, "STATE", tmp_path)
    experiment.quarantine("still broken")
    with pytest.raises(EnvironmentFailure, match="still broken"):
        experiment.check_ready()


def test_a_symptom_that_outlives_the_recovery_closes_the_lab(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    truth = run(monkeypatch, LATE | {"recovered": stage(delay_p95=20)})
    assert truth["validity"] == "environment_failure"
    assert experiment.quarantine_file().exists()


def test_a_foreign_lab_is_not_touched(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse() -> None:
        raise SystemExit("belongs to someone else")

    with pytest.raises(SystemExit):
        run(monkeypatch, LATE, guard=refuse)
    assert fault.log == []


def test_the_next_command_undoes_a_killed_run(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    class Killed(BaseException):
        pass

    def killed(*_: object) -> None:
        raise Killed

    with monkeypatch.context() as patch, pytest.raises(Killed):
        patch.setattr(experiment, "undo", killed)  # as with SIGKILL, no cleanup ran
        run(patch, LATE)
    assert fault.log == ["inject", "verify_injected"]
    assert only_truth()["validity"] == "environment_failure"

    experiment.recover_leftover(nothing)
    assert fault.log == ALL_STEPS and not experiment.active_file().exists()
    experiment.recover_leftover(nothing)  # nothing left to do
    assert fault.log == ALL_STEPS


def test_an_undone_surge_stops_with_its_process() -> None:
    PublishSurge(50).recover()  # a new process has no traffic to slow down
    traffic = FakeTraffic()
    surge = PublishSurge(50)
    surge.inject(traffic)
    assert traffic.publish_rate == 50
    surge.recover()
    surge.recover()
    assert traffic.publish_rate == 5


# ---- commands ----


def test_parameters_are_typed_and_checked() -> None:
    params = Params.parse(["mode=PULL", "hold=30", "restart_worker=true", "unrelated_changes=3"])
    assert (params.mode, params.hold, params.restart_worker, params.unrelated_changes) == (
        "PULL",
        30,
        True,
        3,
    )
    wrong = ("speed=1", "hold=soon", "hold=0", "mode=BOTH", "unrelated_changes=4", "log_change=yes")
    for argument in wrong:
        with pytest.raises(ValueError):
            Params.parse([argument])


def test_runs_counts_every_attempt(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    run(monkeypatch, LATE)
    run(monkeypatch, LATE | {"symptom": stage()})
    run(monkeypatch, LATE | {"baseline": stage(delay_p95=3)})
    experiment.report()
    assert capsys.readouterr().out == (
        "worker_down: 3 runs, effective 1, environment_failure 1, no_impact 1;"
        " no impact in 1 of 2 completed injections\n"
    )


def test_destroy_forgets_the_fault_because_its_data_is_gone(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    experiment.write_json(experiment.active_file(), {})
    experiment.quarantine("still broken")
    monkeypatch.setattr(control, "down", lambda *_: None)
    control.destroy()
    assert not experiment.active_file().exists() and not experiment.quarantine_file().exists()


def test_the_agent_has_no_path_to_the_truth() -> None:
    root = Path(experiment.__file__).parents[1] / "rootcause"
    for file in root.rglob("*.py"):
        assert "truth" not in file.read_text(encoding="utf-8").replace("ground truth", ""), file
