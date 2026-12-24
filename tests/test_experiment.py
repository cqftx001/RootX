"""How an experiment is judged, undone and counted. No Docker needed."""

import errno
import json
import os
import signal
import subprocess
import threading
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import pymysql
import pytest
from confluent_kafka import KafkaError, TopicPartition

import lab.__main__ as control
from lab import experiment, faults, normal, seed, services
from lab import traffic as load
from lab.experiment import EnvironmentFailure, Params
from lab.faults import (
    Fault,
    IndexThenWorker,
    LikeDispatchPending,
    MissingIndex,
    NotConfirmed,
    PublishSurge,
    PullRelationGap,
    WorkerDown,
)
from lab.probe import Probe, QueryCost, Reading, Unreadable
from lab.stages import Stage, judge, summarize
from lab.traffic import LikeTraffic, Publication, Read, Traffic
from rootcause.resources import INVENTORY


def nothing() -> None:
    pass


def stage(**changes: Any) -> Stage:
    healthy = Stage(
        name="symptom",
        start=0,
        end=60,
        decided=61,
        produce_rate=5,
        consume_rate=5,
        min_members=1,
        max_members=1,
        max_lag=0,
        lag_at_end=0,
        published=300,
        rejected=0,
        tracked=300,
        undelivered=0,
        unseen=0,
        delivery_p95=0.3,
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
    PublishSurge(50): stage(delay_p95=25, produce_rate=50, consume_rate=25, max_lag=1_200),
}


# ---- stages ----


def readings(*produced_consumed_members: tuple[int, int, int]) -> list[Reading]:
    return [Reading(10.0 * i, *values) for i, values in enumerate(produced_consumed_members)]


def publication(at: float, seen_at: float | None = None, **changes: Any) -> Publication:
    values = {"author": 1, "fan": 9, "tracked": True, "video": str(at), "delivered_at": seen_at}
    values["accepted_at"] = at + 0.01 if changes.get("video", "") is not None else None
    return Publication(at=at, seen_at=seen_at, **(values | changes))


READ = Read(at=1, ms=5, done_at=1.1, ok=True)


def summary(
    publications: list[Publication],
    reads: list[Read],
    span: list[Reading] | None = None,
    queries: tuple[QueryCost | None, QueryCost | None] = (None, None),
    decided: float = 30,
) -> Stage:
    return summarize(
        "s", span or readings((0, 0, 1), (40, 10, 1), (60, 20, 0)), publications, reads, queries, decided
    )


def test_unseen_publications_count_with_the_time_they_have_waited() -> None:
    result = summary(
        [
            publication(1, 1.5),
            publication(2, 25),  # seen after the stage, while it was still followed
            publication(5),
            publication(8, 31),  # seen after the decision: not known then
            publication(6, tracked=False),
            publication(30),  # belongs to the next stage
        ],
        [READ],
    )
    assert (result.tracked, result.unseen, result.undelivered) == (4, 2, 2)
    assert result.delay_max == 25 and result.delay_p50 == 22
    assert (result.produce_rate, result.consume_rate, result.lag_at_end) == (3, 1, 40)
    assert (result.min_members, result.max_members) == (0, 1)


def test_the_measurement_waits_until_every_publication_is_decided() -> None:
    assert experiment.undecided([publication(1)], [], 0, 20)
    assert experiment.undecided([publication(1, tracked=False, video=None)], [], 0, 20)
    assert experiment.undecided([], [Read(at=1, ms=5)], 0, 20)
    decided = [
        publication(1, 2),
        publication(1, tracked=False),
        publication(1, rejected=True, video=None),
        publication(25),
    ]
    assert not experiment.undecided(decided, [READ, Read(at=25)], 0, 20)


def test_one_unseen_publication_is_not_healthy() -> None:
    fast = [publication(1 + i / 100, 1.5 + i / 100) for i in range(99)]
    assert summary(fast, [READ]).healthy
    result = summary([*fast, publication(19)], [READ], decided=20)  # has waited for one second only
    assert result.delay_p95 < 1 and not result.healthy


def test_delivered_is_not_the_same_as_seen() -> None:
    """The timeline has the video, but no feed response shows it, say because the relation is gone."""
    result = summary([publication(1, delivered_at=1.2)], [READ])
    assert result.undelivered == 0 and result.unseen == 1
    assert result.late and result.delivery_p95 < 1


def test_an_unanswered_publication_is_a_failed_request_not_a_delay() -> None:
    fast = [publication(1 + i / 100, 1.5 + i / 100) for i in range(18)]
    result = summary([*fast, publication(1, video=None), publication(2, video=None)], [READ])
    assert (result.tracked, result.rejected, result.late) == (18, 2, False)
    assert judge(result, {"seen": True})[0] == "indistinguishable"
    late_answer = publication(1, accepted_at=31)
    assert summary([late_answer], [READ]).rejected == 1


def test_missing_measurements_stay_missing() -> None:
    result = summary([], [])
    assert (result.delay_p95, result.read_p95_ms, result.follower_queries, result.rows_per_query) == (
        None,
    ) * 4
    assert not result.healthy and not result.late
    one, none = QueryCost(5, 1, 100), QueryCost(0, 0, 0)
    assert summary([], [], queries=(one, none)).rows_per_query is None  # reset in between
    assert summary([], [], queries=(one, one)).rows_per_query is None  # not executed
    assert summary([], [], queries=(none, one)).rows_per_query == 20


def test_rejected_failed_and_unanswered_requests_are_not_healthy() -> None:
    seen = publication(1, 1.1)
    assert summary([seen], [READ]).healthy
    assert not summary([seen, publication(1, rejected=True, video=None)], [READ]).healthy
    assert summary([seen, publication(1, video=None, tracked=False)], [READ]).rejected == 1  # no answer
    first_page_only = Read(at=1, ms=5, done_at=31, ok=True)  # the other pages came after the decision
    for bad in (Read(at=1, ms=5, done_at=2), Read(at=1), first_page_only):
        assert summary([seen], [READ, bad]).failed_reads == 1
        assert not summary([seen], [READ, bad]).healthy
    assert not summary([seen], []).healthy


class FakeAdmin:
    def __init__(self, oldest: int) -> None:
        self.oldest = oldest

    def list_offsets(self, request: dict[TopicPartition, object]) -> dict[TopicPartition, Any]:
        class Future:
            def result(_, timeout: float) -> Any:
                return SimpleNamespace(offset=self.oldest)

        return {partition: Future() for partition in request}


def test_an_offset_is_never_made_up() -> None:
    source = object.__new__(Probe)
    source._admin, source._topic = FakeAdmin(oldest=40), "video.published"
    source._partitions = [TopicPartition("video.published", i) for i in range(2)]
    source._last = {}
    good, never = TopicPartition("video.published", 0, 7), TopicPartition("video.published", 1, -1001)
    assert source._positions([good, never]) == {
        0: 7,
        1: 40,
    }  # not zero
    with pytest.raises(Unreadable, match="partitions"):
        source._positions([good])

    class Failed:
        partition, offset, error = 1, 5, KafkaError(KafkaError._TIMED_OUT)

    with pytest.raises(Unreadable, match="partition 1"):
        source._positions([good, Failed()])


def test_an_offset_that_goes_back_is_not_a_rate() -> None:
    source = object.__new__(Probe)
    source._last = {}
    assert source._forward("committed", {0: 5, 1: 9}) == 14
    with pytest.raises(Unreadable, match="partition 0 went back"):  # although the sum has grown
        source._forward("committed", {0: 4, 1: 20})


# ---- the load ----


@pytest.mark.parametrize("rate", [5, 15, 50])
def test_the_tracked_publications_cover_all_fans(rate: float) -> None:
    generator = Traffic("PUSH", rate, 10)
    authors = load.rounds(generator._authors)
    for number in range(int(60 * rate)):
        generator._publish(next(authors), number / rate)
    by_fan = Counter(p.fan for p in generator._tracked)
    assert set(by_fan) == set(seed.READERS)
    assert max(by_fan.values()) < 2 * len(generator._tracked) / len(seed.READERS)


def test_a_reader_is_the_last_fan_of_every_author() -> None:
    authors = (*seed.PUSH_AUTHORS, *seed.PULL_AUTHORS)
    assert {max(seed.fans_of(author)) for author in authors} == set(seed.READERS)


class FakeClient:
    def __init__(self, pages: list[list[str]]) -> None:
        self.pages = pages
        self.asked: list[str | None] = []

    def feed(self, user: int, cursor: str | None, size: int) -> dict[str, Any]:
        self.asked.append(cursor)
        number = int(cursor or 0)
        more = str(number + 1) if number + 1 < len(self.pages) else None
        return {"items": [{"videoId": video} for video in self.pages[number]], "nextCursor": more}


def test_a_read_looks_for_delivered_videos_only_as_far_as_needed() -> None:
    generator = Traffic("PUSH", 5, 10)
    reader = seed.READERS[0]
    delivered = publication(1, None, fan=reader, video="b", delivered_at=1.0)
    waiting = publication(1, None, fan=reader, video="z")
    foreign = publication(1, None, fan=reader + 1, video="a", delivered_at=1.0)
    generator._tracked = [delivered, waiting, foreign]
    generator._client = FakeClient([["a"], ["b"], ["c"]])
    generator._read(reader, 1.0)()
    assert generator._client.asked == [None, "1"]
    assert delivered.seen_at and not waiting.seen_at and not foreign.seen_at
    assert generator.reads[0].ok and generator.reads[0].ms is not None


def test_every_like_is_new_and_counts_once_mysql_has_it(monkeypatch: pytest.MonkeyPatch) -> None:
    generator = LikeTraffic(2, 10)
    accepted: list[tuple[int, str]] = []
    generator._client = SimpleNamespace(
        publish=lambda author: f"v{author}-{len(accepted)}", like=lambda *pair: accepted.append(pair)
    )
    generator._prepare()
    for number in range(30):
        generator._publish(0, float(number))()
    assert len(set(accepted)) == 30 and {fan for fan, _ in accepted} == set(seed.READERS)
    first, second = generator._tracked[:2]
    monkeypatch.setattr(load.probe, "stored_likes", lambda pairs: {pairs[0]})
    generator._look([first, second])
    assert first.delivered_at and second.delivered_at is None


def test_a_generator_that_cannot_keep_up_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    generator = Traffic("PUSH", 5, 10)
    monkeypatch.setattr(load, "MAX_WAITING", 3)
    release = threading.Event()
    with ThreadPoolExecutor(1) as pool:
        generator._watched(generator._arrivals, pool, lambda: 1000.0, lambda _: release.wait)
        release.set()
    assert "3 requests are waiting" in generator.broken[0]


def test_an_unexpected_answer_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    generator = Traffic("PUSH", 5, 10)
    generator._client = object()
    generator._watched(generator._read(seed.READERS[0], 1.0))
    assert "AttributeError" in generator.broken[0]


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


def test_a_peak_on_a_missing_index_is_not_proof_of_slowness() -> None:
    peak = stage(delay_p95=30, produce_rate=10, consume_rate=6, rows_per_query=400_000)
    assert judge(peak, MissingIndex().signature(BASELINE, peak))[0] == "indistinguishable"


def test_the_signatures_use_the_limits_of_the_evidence() -> None:
    stuck = stage(delay_p95=30, consume_rate=0, rows_per_query=400_000)
    assert judge(stuck, MissingIndex().signature(BASELINE, stuck))[0] == "indistinguishable"
    dearer = stage(delay_p95=25, produce_rate=50, consume_rate=25, max_lag=1_200, rows_per_query=1_500)
    assert judge(dearer, PublishSurge(50).signature(BASELINE, dearer))[0] == "indistinguishable"


def test_a_surge_that_the_consumer_keeps_up_with_is_not_the_cause() -> None:
    symptom = stage(delay_p95=12, produce_rate=50, consume_rate=50)
    assert judge(symptom, PublishSurge(50).signature(BASELINE, symptom))[0] == "indistinguishable"


def test_a_surge_needs_the_query_cost_to_be_known() -> None:
    surge = SYMPTOMS[next(fault for fault in SYMPTOMS if fault.type == "traffic.surge")]
    unknown = replace(surge, rows_per_query=None)
    assert judge(unknown, PublishSurge(50).signature(BASELINE, unknown))[0] == "indistinguishable"


def test_failed_requests_are_an_impact_even_without_delay() -> None:
    symptom = stage(failed_reads=3)
    assert judge(symptom, {"seen": True})[0] == "indistinguishable"


def test_a_run_without_a_fault_has_to_be_healthy() -> None:
    assert judge(stage(), None)[0] == "control"
    assert judge(stage(delay_p95=8), None)[0] == "environment_failure"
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
    recovery = "undo it"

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
    broken: ClassVar[list[str]] = []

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
    monkeypatch.setattr(experiment, "Probe", lambda *_: None)
    monkeypatch.setattr(experiment, "check_ready", lambda *_: None)
    monkeypatch.setattr(experiment, "clear_change_log", nothing)
    monkeypatch.setattr(experiment, "wait_for_backlog", lambda *_: [])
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
    truth = run(monkeypatch, LATE | {"baseline": stage(delay_p95=4)})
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

    # The caller of pytest may ignore some signals; the test is about a run in the foreground.
    usual = signal.default_int_handler if number == signal.SIGINT else signal.SIG_DFL
    inherited = signal.signal(number, usual)
    try:
        with pytest.raises(KeyboardInterrupt):
            run(monkeypatch, LATE | {"symptom": interrupted})
        assert signal.getsignal(number) is usual
    finally:
        signal.signal(number, inherited)
    assert fault.log == ALL_STEPS
    assert only_truth()["validity"] == "environment_failure"
    assert not experiment.quarantine_file().exists()
    assert experiment.active_file().exists()  # nobody has checked the business yet

    experiment.recover_leftover(nothing)
    assert fault.log == [*ALL_STEPS, "recover", "verify_recovered"]
    assert not experiment.active_file().exists()


def test_a_service_started_during_the_recovery_can_be_stopped() -> None:
    with experiment.uninterrupted():
        os.kill(os.getpid(), signal.SIGTERM)  # does not stop the recovery
        child = subprocess.Popen(["sleep", "30"])
    child.terminate()
    assert child.wait(5) == -signal.SIGTERM


def test_a_full_disk_does_not_prevent_the_recovery(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    experiment.write_json(experiment.active_file(), {"phase": "injected"})

    def full(*_: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(experiment, "write_json", full)
    experiment.undo(fault, nothing)
    assert fault.log == ["recover", "verify_recovered"]


def test_a_failed_recovery_closes_the_lab(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    fault.fail["verify_recovered"] = NotConfirmed("still broken")
    truth = run(monkeypatch, LATE)
    assert truth["validity"] == "environment_failure"
    assert "still broken" in experiment.quarantine_file().read_text(encoding="utf-8")
    assert experiment.active_file().exists()  # a later command can still try


@pytest.mark.parametrize(
    ("scenario", "params"),
    [("missing_index", {"path": "likes", "mode": "PULL"}), ("like_dispatch_pending", {})],
)
def test_a_scenario_runs_only_on_its_own_path(scenario: str, params: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="path=likes"):
        experiment.Run(scenario, Params(**params), nothing)


def test_likes_need_the_videos_of_pull_authors() -> None:
    with pytest.raises(ValueError, match="path"):
        Params(path="likes")
    likes, feed = Params.parse(["path=likes"]), Params()
    assert (likes.group, likes.rate) == ("streamhub-like-write-behind", 2)
    assert (feed.group, feed.rate) == ("streamhub-feed-fanout", 5)


def test_likes_go_along_only_where_both_can_suffer() -> None:
    assert Params.parse(["likes_too=2"]).likes_too == 2
    for wrong in ({"likes_too": -1}, {"likes_too": 2, "mode": "PULL"}):
        with pytest.raises(ValueError, match="likes_too"):
            Params(**wrong)
    with pytest.raises(ValueError, match="likes_too"):
        experiment.Run("publish_surge", Params(likes_too=2), nothing)


@pytest.mark.parametrize(
    ("likes", "validity"),
    [
        ({}, "effective"),
        ({"symptom": BASELINE}, "environment_failure"),  # they went on as if nothing had happened
        ({"baseline": stage(delay_p95=20)}, "environment_failure"),
        ({"recovered": stage(delay_p95=20)}, "environment_failure"),
    ],
)
def test_one_cause_has_to_reach_both_paths(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch, likes: dict[str, Stage], validity: str
) -> None:
    dead = stage(delay_p95=50, consume_rate=0, min_members=0, max_members=0, lag_at_end=80)
    beside = {"baseline": BASELINE, "symptom": dead, "recovered": BASELINE} | likes
    monkeypatch.setattr(experiment, "LikeTraffic", FakeTraffic)

    def measure(self: experiment.Run, name: str, *_: object) -> Stage:
        self.like_stages[name] = beside[name]
        return LATE[name]

    monkeypatch.setattr(experiment.Run, "_stage", measure)
    truth = experiment.Run("worker_down", Params(likes_too=2), nothing).execute()
    assert truth["validity"] == validity
    assert (truth["also_affected"].keys() == {"likes"}) is (validity == "effective")
    assert experiment.quarantine_file().exists() is ("recovered" in likes)


def test_unsent_likes_are_told_from_a_dead_worker() -> None:
    unsent, dead = LikeDispatchPending(), WorkerDown("streamhub-like-write-behind")
    nothing_sent = stage(delay_p95=57, produce_rate=0, consume_rate=0)
    no_worker = stage(delay_p95=57, consume_rate=0, min_members=0, max_members=0, lag_at_end=80)
    assert judge(nothing_sent, unsent.signature(BASELINE, nothing_sent))[0] == "effective"
    assert judge(no_worker, dead.signature(BASELINE, no_worker))[0] == "effective"
    assert judge(no_worker, unsent.signature(BASELINE, no_worker))[0] == "indistinguishable"
    assert judge(nothing_sent, dead.signature(BASELINE, nothing_sent))[0] == "indistinguishable"


def test_the_likes_are_recovered_once_none_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    fault, left = LikeDispatchPending(), [3, 1, 0]
    monkeypatch.setattr(faults.time, "sleep", lambda _: None)
    monkeypatch.setattr(faults.probe, "waiting_likes", lambda: left.pop(0))
    monkeypatch.setattr(fault, "_limit", lambda: "1048588")
    assert fault.verify_recovered()["waiting_likes"] == 0 and not left
    monkeypatch.setattr(fault, "_limit", lambda: "1")
    with pytest.raises(NotConfirmed, match="still 1"):
        fault.verify_recovered()


def test_a_harmless_window_is_short(monkeypatch: pytest.MonkeyPatch) -> None:
    assert normal.judge_window(stage(delay_max=8.0))[0] == "control"
    for wrong in ({"delay_max": 10.0}, {"delay_max": 4.0, "unseen": 1}, {"delay_max": None}, {"rejected": 1}):
        assert normal.judge_window(stage(**wrong))[0] == "environment_failure", wrong


def test_fresh_likes_are_watched_and_the_slowest_kept() -> None:
    quick, slow = publication(10, 10.5), publication(11, 14)
    fresh = [publication(20 + i) for i in range(4)]
    before = publication(1)
    generator = SimpleNamespace(publications=[before, slow, quick, *fresh])
    # However many are fresh, the one that waited in a restart is not pushed out.
    assert experiment.candidates_for_likes(generator, 5) == [quick, slow, fresh[0]]


def test_a_like_is_looked_up_by_its_user_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ten users like the same video. That one of them sees it says nothing about the complaint."""
    now = experiment.now()
    theirs = publication(now - 30, now - 29, fan=8, video="7", accepted_at=now - 30)
    asked = publication(now - 20, None, fan=9, video="7", accepted_at=now - 20)
    run = experiment.Run("no_fault", Params(path="likes", mode="PULL"), nothing)

    def cut(*_: object) -> float:
        run.recording = {"complaint": experiment.subject(asked).model_dump(exclude_none=True)}
        return now

    monkeypatch.setattr(run, "_cut", cut)
    monkeypatch.setattr(experiment.snapshot, "load", lambda folder: None)
    # What the recording saw arrive has arrived, even if the load generator had not looked again by then.
    for recorded in (False, True):
        monkeypatch.setattr(experiment, "arrived", lambda _, recorded=recorded: recorded)
        run._cut_traffic(None, SimpleNamespace(publications=[theirs, asked]))
        assert run.recording["unseen_at_cutoff"] is not recorded


def test_a_quarantined_lab_refuses(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(experiment, "STATE", tmp_path)
    experiment.quarantine("still broken")
    with pytest.raises(EnvironmentFailure, match="still broken"):
        experiment.check_ready("PUSH")


def test_a_symptom_that_outlives_the_recovery_closes_the_lab(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    truth = run(monkeypatch, LATE | {"recovered": stage(delay_p95=20)})
    assert truth["validity"] == "environment_failure"
    assert experiment.quarantine_file().exists()


def test_the_journal_outlives_a_crash_after_the_recovery(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken() -> Stage:
        raise RuntimeError("Kafka does not answer")

    with pytest.raises(RuntimeError):
        run(monkeypatch, LATE | {"recovered": broken})
    assert fault.log == ALL_STEPS and experiment.active_file().exists()


def test_a_worker_restart_is_undone_like_a_stopped_worker(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(_: str) -> None:
        assert json.loads(experiment.active_file().read_text())["scenario"] == "worker_down"
        raise KeyboardInterrupt

    monkeypatch.setattr(experiment.services, "stop", interrupted)
    monkeypatch.setattr(experiment, "WorkerDown", lambda *_: fault)
    with pytest.raises(KeyboardInterrupt):
        experiment.Run("no_fault", Params(restart_worker=True), nothing).execute()
    assert fault.log == ["recover", "verify_recovered"] and experiment.active_file().exists()


def test_a_peak_cannot_replace_the_surge() -> None:
    with pytest.raises(ValueError, match="peak_rate"):
        experiment.Run("publish_surge", Params(peak_rate=5), nothing)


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


def test_a_worker_that_is_still_stopping_is_not_taken_for_a_recovered_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    steps: list[str] = []
    monkeypatch.setattr(services, "stop", lambda name: steps.append(f"stop {name}"))
    monkeypatch.setattr(services, "start", lambda name: steps.append(f"start {name}"))
    WorkerDown().recover()
    assert steps == ["stop worker", "start worker"]  # stop waits for the exit


def test_a_broken_generator_voids_the_normal_case(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken() -> dict[str, Any]:
        FakeTraffic.broken.append("too slow")
        return normal.EXPECTED

    monkeypatch.setattr(FakeTraffic, "broken", [])
    monkeypatch.setattr(experiment.normal, "pull_author", broken)
    monkeypatch.setattr(experiment.Run, "_stage", lambda *_: BASELINE)
    truth = experiment.Run("pull_author", Params(), nothing).execute()
    assert truth["validity"] == "environment_failure" and "too slow" in truth["reason"]


class TwoFaults(FakeFault):
    causes = [{"type": "first", "target": "a"}, {"type": "second", "target": "b"}]

    def add(self, _: object, begins: Callable[[], None]) -> dict[str, Any]:
        begins()
        self.log.append("add")
        return {"seen": True}


def test_the_second_fault_waits_for_its_moment(fault: FakeFault, monkeypatch: pytest.MonkeyPatch) -> None:
    both = TwoFaults()
    monkeypatch.setitem(experiment.FAULTS, "index_then_worker", lambda _: both)

    def measure(self: experiment.Run, name: str, *_: object) -> Stage:
        if name == "symptom":
            for elapsed in (0, 24, 25, 40):
                self._add_second(None, elapsed)
        return LATE[name]

    monkeypatch.setattr(experiment.Run, "_stage", measure)
    truth = experiment.Run("index_then_worker", Params(), nothing).execute()
    assert both.log == ["inject", "verify_injected", "add", "recover", "verify_recovered"]
    assert truth["effective_causes"] == both.causes
    first, second = truth["injected_factors"]
    assert first["started_at"] <= second["started_at"] <= second["stopped_at"]
    assert set(truth["evidence"]) == {"mysql.missing_index", "kafka.consumer_down"}


def test_a_second_fault_that_never_came_is_not_recorded(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(experiment.FAULTS, "index_then_worker", lambda _: TwoFaults())
    monkeypatch.setattr(experiment.Run, "_stage", lambda self, name, *_: LATE[name])
    truth = experiment.Run("index_then_worker", Params(), nothing).execute()
    assert [factor["type"] for factor in truth["injected_factors"]] == ["first"]


@pytest.mark.parametrize("begun", [True, False])
def test_an_interrupted_second_fault_is_on_record_if_it_began(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch, begun: bool
) -> None:
    def broken(_: object, begins: Callable[[], None]) -> dict[str, Any]:
        if begun:
            begins()
        raise NotConfirmed("still there")

    both = TwoFaults()
    monkeypatch.setitem(experiment.FAULTS, "index_then_worker", lambda _: both)
    monkeypatch.setattr(both, "add", broken)

    def measure(self: experiment.Run, name: str, *_: object) -> Stage:
        if name == "symptom":
            self._add_second(None, 25)
        return LATE[name]

    monkeypatch.setattr(experiment.Run, "_stage", measure)
    truth = experiment.Run("index_then_worker", Params(), nothing).execute()
    assert truth["validity"] == "environment_failure" and truth["effective_causes"] == []
    assert [factor["type"] for factor in truth["injected_factors"]] == ["first", "second"][: 1 + begun]


def test_both_parts_of_two_faults_have_to_show() -> None:
    fault = IndexThenWorker()
    late = stage(delay_p95=50, consume_rate=1, min_members=0, max_members=1, rows_per_query=400_000)
    assert judge(late, fault.signature(BASELINE, late))[0] == "indistinguishable"  # the worker never stopped
    fault._slow_rate = 2
    assert judge(late, fault.signature(BASELINE, late))[0] == "effective"
    fault._slow_rate = 5  # the index made no difference
    assert judge(late, fault.signature(BASELINE, late))[0] == "indistinguishable"


def test_a_lost_relation_is_not_a_slow_fan_out() -> None:
    gap = PullRelationGap()
    unseen = stage(delay_p95=50, unseen=300)
    assert judge(unseen, gap.signature(BASELINE, unseen))[0] == "effective"
    stuck = replace(unseen, undelivered=300)
    assert judge(stuck, gap.signature(BASELINE, stuck))[0] == "indistinguishable"


@pytest.mark.parametrize(
    ("scenario", "params"),
    [
        ("pull_relation_gap", Params()),
        ("index_then_worker", Params(second_at=5)),
        ("index_then_worker", Params(second_at=50)),
    ],
)
def test_parameters_that_make_no_sense_together_are_refused(scenario: str, params: Params) -> None:
    with pytest.raises(ValueError):
        experiment.Run(scenario, params, nothing)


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
    run(monkeypatch, LATE | {"baseline": stage(delay_p95=4)})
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


def test_no_connection_settings_for_a_broken_lab(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    control.env()
    assert "ROOTCAUSE_MYSQL_HOST" in capsys.readouterr().out
    mine = {"pid": os.getpid(), "process": services.process_identity(os.getpid())}
    experiment.write_json(experiment.active_file(), {"phase": "injected", **mine})
    control.env()  # a running experiment: this is what the agent is for
    for left in (mine | {"phase": "recovering"}, mine | {"phase": "injected", "process": "gone"}):
        experiment.write_json(experiment.active_file(), left)
        with pytest.raises(SystemExit, match="left its fault"):
            control.env()
    experiment.quarantine("still broken")
    with pytest.raises(SystemExit, match="quarantined"):
        control.env()


def test_the_agent_has_no_path_to_the_truth() -> None:
    root = Path(experiment.__file__).parents[1] / "rootcause"
    for file in root.rglob("*.py"):
        assert "truth" not in file.read_text(encoding="utf-8").replace("ground truth", ""), file


def test_a_recording_is_only_a_sample_if_the_complaint_fits_the_label(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(experiment, "STATE", tmp_path)

    def usable(validity: str, unseen: bool | None, scenario: str = "missing_index") -> bool:
        run = experiment.Run(scenario, Params(), nothing)
        run.recording = {} if unseen is None else {"unseen_at_cutoff": unseen}
        run.recording["snapshot_id"] = "s"
        return run._write(validity, "")["recording"]["usable"]

    assert usable("effective", True) and not usable("effective", False)  # the video had arrived by then
    assert usable("control", False, "no_fault") and not usable("control", True, "no_fault")
    assert usable("control", None, "pull_author")  # checked one by one instead
    assert not usable("environment_failure", True) and not usable("no_impact", False)
    assert experiment.Run("no_fault", Params(), nothing)._write("control", "")["recording"] is None


def test_a_complaint_is_about_something_published_during_the_symptom() -> None:
    generator = Traffic("PUSH", 5, 10)
    before, during, fresh = publication(-60), publication(-30), publication(-3)
    seen = [publication(-29 + i, -28.5 + i) for i in range(5)]
    for p in (before, during, *seen, fresh):
        p.at += experiment.now()
        p.accepted_at = p.at
    generator.publications = [before, during, *seen, fresh]
    now = experiment.now()
    assert experiment.candidates(generator, now - 40) == [during]
    during.seen_at = now
    assert experiment.candidates(generator, now - 40) == seen[-3:]


def test_a_failed_recording_does_not_cut_the_recovery_short(
    fault: FakeFault, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Recorder:
        def __init__(self, *_: object) -> None:
            pass

        def __enter__(self) -> None:
            pass

        def __exit__(self, *_: object) -> None:
            pass

        def cut(self, _: object) -> None:
            raise PermissionError(13, "the disk lacks everything")

    monkeypatch.setattr(experiment, "Recorder", Recorder)

    def measure(self: experiment.Run, *_: object) -> Stage:
        self.stages.append(BASELINE)
        return BASELINE

    monkeypatch.setattr(experiment.Run, "_stage", measure)
    truth = experiment.Run("worker_down", Params(record=True), nothing).execute()
    assert truth["validity"] == "environment_failure" and "lacks everything" in truth["reason"]
    assert truth["recording"] is None and truth["recovery_confirmed"]
    assert not experiment.active_file().exists() and not experiment.quarantine_file().exists()


def test_a_lack_of_free_ports_is_waited_out_and_nothing_else(monkeypatch: pytest.MonkeyPatch) -> None:
    causes = [errno.EADDRNOTAVAIL, errno.EADDRNOTAVAIL, None, errno.ECONNREFUSED]

    def connect(**_: object) -> str:
        if (number := causes.pop(0)) is None:
            return "connected"
        error = pymysql.OperationalError(2003, "no connection")
        error.original_exception = OSError(number, "")
        raise error

    monkeypatch.setattr(experiment.probe.pymysql, "connect", connect)
    monkeypatch.setattr(experiment.probe.time, "sleep", lambda _: None)
    assert experiment.probe.root_connection() == "connected"
    with pytest.raises(pymysql.OperationalError):
        experiment.probe.root_connection()
