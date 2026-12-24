"""One stopped worker has symptoms on two paths, and a restart that did no harm is none of the causes."""

from typing import Any

import pytest
from scenes import Make, at, group, queued, reading, scene, series, writers

from eval.facts import GROUP, TOPIC, WORKER
from eval.oracle import Submission, judge
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis.engine import diagnose
from rootcause.diagnosis.search import search
from rootcause.render import as_text

DOWN = "kafka.consumer_down"
RESTART: dict[str, Any] = {"rule_out": ((DOWN, WORKER),)}


def replacing(scenario: str, *new: SnapshotReading) -> list[SnapshotReading]:
    def question(r: SnapshotReading) -> tuple[Any, ...]:
        return r.tool, *(r.args.get(name) for name in ("metric", "target", "group"))

    old = {question(r) for r in new}
    return [*(r for r in scene(scenario) if question(r) not in old), *new]


def logged(*entries: tuple[float, str, str]) -> SnapshotReading:
    changes = [
        {"at": at(seconds).isoformat(), "service": service, "kind": kind, "summary": "routine"}
        for seconds, service, kind in entries
    ]
    return reading("change_log", {"minutes": 120}, 55, {"changes": changes})


def solve(sample: Sample) -> Submission:
    return run(lambda incident, box: diagnose(incident, box, search), sample)


def text(result: Submission) -> str:
    return as_text(result.report, {e.evidence_id: e for e in result.evidence})


# ---- two symptoms ----


def test_the_likes_belong_to_the_same_cause(make: Make) -> None:
    sample = make("worker_down", replacing("worker_down", writers(0, 50)), also=("B2",))
    result = solve(sample)
    assert judge(sample, result).passed
    [claim] = result.report.root_causes
    assert claim.type == DOWN and "50 条点赞消息" in claim.explanation
    assert result.report.impact.affected == ["B1", "B2"] and "点赞落库同时受影响" in text(result)


@pytest.mark.parametrize("likes", [writers(0, 0), writers(1, 50)])
def test_a_path_on_which_nothing_waits_for_the_worker_does_not_suffer(
    make: Make, likes: SnapshotReading
) -> None:
    sample = make("worker_down", replacing("worker_down", likes))
    result = solve(sample)
    assert judge(sample, result).passed
    assert result.report.impact.affected == ["B1"] and "点赞" not in text(result)


def test_what_nobody_saw_of_the_other_path_is_said(make: Make) -> None:
    unseen = [r for r in scene("worker_down") if r != writers(0)]
    result = solve(make("worker_down", unseen))
    assert result.report.impact.affected == ["B1"]
    assert any("点赞落库" in told for told in result.report.unknowns)


def test_the_feed_belongs_to_the_cause_of_the_missing_like(make_like: Make) -> None:
    stuck = reading("kafka_group_describe", {"group": GROUP}, 60, group(0, queued(30)))
    sample = make_like("like_worker_down", stuck, also=("B1",))
    result = solve(sample)
    assert judge(sample, result).passed
    assert result.report.impact.affected == ["B2", "B1"]


@pytest.mark.parametrize("scenario", ["missing_index", "publish_surge"])
def test_another_cause_does_not_reach_the_likes(make: Make, scenario: str) -> None:
    sample = make(scenario, replacing(scenario, writers(1, 50)))
    report = solve(sample).report
    assert report.impact.affected == ["B1"] and not any("点赞" in told for told in report.unknowns)


# ---- a restart before the trouble ----


def test_a_harmless_restart_is_ruled_out(make: Make) -> None:
    log = logged((-60, WORKER, "restart"), (-300, WORKER, "config"))
    sample = make("publish_surge", replacing("publish_surge", log), **RESTART)
    result = solve(sample)
    assert judge(sample, result).passed
    [entry] = [r for r in result.report.ruled_out if r.type == DOWN]
    assert f"{at(-60):%H:%M:%S} 的 worker 重启也不是原因" in entry.reason
    told = text(result)
    assert told.count("（已排除，见下）") == 1 and told.count("是否有关需要人工判断") == 1


@pytest.mark.parametrize(
    "readings",
    [
        [logged((-20, WORKER, "restart"))],  # the first rates still cover the restart
        [logged((-60, WORKER, "restart"), (20, WORKER, "restart"))],  # one more, in between
        [logged((-60, WORKER, "deploy"))],  # other code may be slower for good
        [logged((-60, "streamhub-api", "restart"))],
        [logged((-60, WORKER, "restart")), series("consume_rate", GROUP, 3, 6)],  # behind ever since
    ],
)
def test_no_restart_is_cleared_without_proof(make: Make, readings: list[SnapshotReading]) -> None:
    sample = make("publish_surge", replacing("publish_surge", *readings))
    result = solve(sample)
    assert judge(sample, result).correct
    assert "重启也不是原因" not in text(result) and "已排除，见下" not in text(result)


def test_a_restart_before_a_slow_query_is_left_to_a_person(make: Make) -> None:
    """The consumer became slower. That an index is missing explains it, and does not clear the restart."""
    log = logged((-60, WORKER, "restart"))
    result = solve(make("missing_index", replacing("missing_index", log)))
    assert result.report.verdict == "fault" and "已排除，见下" not in text(result)


def test_the_arrivals_are_part_of_the_proof(make: Make) -> None:
    """That the group kept up is a comparison with what arrived."""
    log = logged((-60, WORKER, "restart"))
    sample = make("publish_surge", replacing("publish_surge", log), **RESTART)
    result = solve(sample)
    [entry] = [r for r in result.report.ruled_out if r.type == DOWN]
    known = {e.evidence_id: e for e in result.evidence}
    assert any(TOPIC in known[i].summary for i in entry.evidence_ids)
