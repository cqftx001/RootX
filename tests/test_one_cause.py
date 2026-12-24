"""One stopped worker has symptoms on two paths, and a restart that did no harm is none of the causes."""

from typing import Any

import pytest
from scenes import Make, at, reading, scene, series

from eval import reference
from eval.facts import GROUP, LIKE_GROUP, TOPIC, WORKER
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

PILE_UP = series("group_lag", LIKE_GROUP, 0, 1)


def test_the_likes_belong_to_the_same_cause(make: Make) -> None:
    sample = make("worker_down", replacing("worker_down", PILE_UP), also=("B2",))
    result = solve(sample)
    assert judge(sample, result).passed
    [claim] = result.report.root_causes
    assert claim.type == DOWN and "点赞消息从 40 条增加到 60 条" in claim.explanation
    assert result.report.impact.affected == ["B1", "B2"] and "点赞落库同时受影响" in text(result)
    assert "点赞落库的消费组没有成员" in text(result)  # in the timeline, too


@pytest.mark.parametrize(
    "likes",
    [
        [],
        [PILE_UP, series("group_members", LIKE_GROUP, 1, 1)],  # another consumer is there
        [series("group_lag", LIKE_GROUP, 50, 50 / 60)],  # they have been waiting since before
    ],
)
def test_a_path_on_which_nothing_waits_for_the_worker_does_not_suffer(
    make: Make, likes: list[SnapshotReading]
) -> None:
    sample = make("worker_down", replacing("worker_down", *likes))
    result = solve(sample)
    assert judge(sample, result).passed
    assert result.report.impact.affected == ["B1"] and "同时受影响" not in text(result)


def test_what_had_piled_up_when_the_worker_stopped_is_not_its_doing(make: Make) -> None:
    """It rose to 50 while everybody was there, in the last seconds before the stop, and stayed."""
    values = [0] * 6 + [50] * 7
    points = [{"at": at(5 * i).isoformat(), "value": v} for i, v in enumerate(values)]
    data = {"metric": "group_lag", "target": LIKE_GROUP, "samples": points}
    early = PILE_UP.model_copy(update={"data": data})
    result = solve(make("worker_down", replacing("worker_down", early)))
    assert result.report.impact.affected == ["B1"]
    assert any("不知道是不是同一个原因" in told for told in result.report.unknowns)


def test_most_of_the_queue_may_be_older_than_the_stop(make: Make) -> None:
    """200 were waiting while everybody was there. The stop explains what came on top, not those."""
    old = series("group_lag", LIKE_GROUP, 200, 200 / 60)
    points = [s | {"value": 200 + max(0, i - 6)} for i, s in enumerate(old.data["samples"])]
    old = old.model_copy(update={"data": old.data | {"samples": points}})
    result = solve(make("worker_down", replacing("worker_down", old)))
    assert result.report.impact.affected == ["B1", "B2"]
    assert any("已经有 200 条在等，原因不清楚" in told for told in result.report.unknowns)
    fresh = solve(make("worker_down", replacing("worker_down", PILE_UP)))
    assert not any("条在等，原因不清楚" in told for told in fresh.report.unknowns)


def test_a_consumer_that_was_gone_before_has_another_trouble(make: Make) -> None:
    alone = series("group_members", LIKE_GROUP, 0, 0)
    result = solve(make("worker_down", replacing("worker_down", PILE_UP, alone)))
    assert result.report.impact.affected == ["B1"]
    assert any("在 worker 停止之前就没有成员" in told for told in result.report.unknowns)


def test_a_stop_before_the_window_is_looked_up(make: Make) -> None:
    """The worker was down when the window began, so what was before is in the baseline."""

    def stopped(metric: str, target: str, before: float, after: float) -> SnapshotReading:
        found = series(metric, target, before, after)
        points = [
            {"at": at(5 * i).isoformat(), "value": before if i < 4 else after * (i if "lag" in metric else 1)}
            for i in range(13)
        ]
        return found.model_copy(update={"data": {"metric": metric, "target": target, "samples": points}})

    early = [
        stopped("service_up", WORKER, 1, 0),
        stopped("group_members", GROUP, 1, 0),
        stopped("group_members", LIKE_GROUP, 1, 0),
        stopped("group_lag", LIKE_GROUP, 0, 5),
    ]
    sample = make("worker_down", replacing("worker_down", *early), also=("B2",))
    result = solve(sample)
    assert judge(sample, result).passed and result.report.impact.affected == ["B1", "B2"]


def test_what_nobody_saw_of_the_other_path_is_said(make: Make) -> None:
    unseen = [r for r in scene("worker_down") if r.args.get("target") != LIKE_GROUP]
    result = solve(make("worker_down", unseen))
    assert result.report.impact.affected == ["B1"]
    assert any("点赞落库" in told for told in result.report.unknowns)


def test_the_feed_belongs_to_the_cause_of_the_missing_like(make_like: Make) -> None:
    stuck = series("group_lag", GROUP, 0, 1)
    sample = make_like("like_worker_down", stuck, also=("B1",))
    result = solve(sample)
    assert judge(sample, result).passed
    assert result.report.impact.affected == ["B2", "B1"]


@pytest.mark.parametrize("scenario", ["missing_index", "publish_surge"])
def test_another_cause_does_not_reach_the_likes(make: Make, scenario: str) -> None:
    sample = make(scenario, replacing(scenario, PILE_UP))
    report = solve(sample).report
    assert report.impact.affected == ["B1"] and not any("点赞" in told for told in report.unknowns)


# ---- a restart before the trouble ----


def test_harmless_restarts_are_ruled_out(make: Make) -> None:
    log = logged((-60, WORKER, "restart"), (-200, WORKER, "restart"), (-300, WORKER, "config"))
    sample = make("publish_surge", replacing("publish_surge", log), **RESTART)
    result = solve(sample)
    assert judge(sample, result).passed
    [entry] = [r for r in result.report.ruled_out if r.type == DOWN]
    assert f"{at(-200):%H:%M:%S}、{at(-60):%H:%M:%S} 的 worker 重启也不是原因" in entry.reason
    # The queue is long later on, so the reason must name the period.
    usual = sample.snapshot.incident.baseline
    assert f"对照时段（{usual.start:%H:%M:%S} 到 {usual.end:%H:%M:%S}）" in entry.reason
    assert all(len(line) > 1 for line in result.report.unknowns)
    told = text(result)
    assert told.count("（已排除，见下）") == 2 and told.count("是否有关需要人工判断") == 1


@pytest.mark.parametrize(
    "readings",
    [
        [logged((-20, WORKER, "restart"))],  # the first rates still cover the restart
        [logged((-60, WORKER, "restart"), (20, WORKER, "restart"))],  # one more, in between
        [logged((-60, WORKER, "deploy"))],  # other code may be slower for good
        [logged((-60, "streamhub-api", "restart"))],
        [logged((-60, WORKER, "restart")), series("consume_rate", GROUP, 3, 6)],  # behind ever since
        # Nearly as fast as what arrived, and never caught up.
        [
            logged((-60, WORKER, "restart")),
            series("consume_rate", GROUP, 4.1, 6),
            series("group_lag", GROUP, 40, 3),
        ],
    ],
)
def test_no_restart_is_cleared_without_proof(make: Make, readings: list[SnapshotReading]) -> None:
    sample = make("publish_surge", replacing("publish_surge", *readings))
    result = solve(sample)
    assert judge(sample, result).correct
    assert "重启也不是原因" not in text(result) and "已排除，见下" not in text(result)


def test_a_missing_sample_may_have_been_the_backlog(make: Make) -> None:
    lag = series("group_lag", GROUP, 0, 1)
    kept = [s for s in lag.data["samples"] if s["at"] != at(15).isoformat()]
    gappy = lag.model_copy(update={"data": lag.data | {"samples": kept}})
    log = logged((-60, WORKER, "restart"))
    sample = make("publish_surge", replacing("publish_surge", log, gappy), **RESTART)
    assert "重启也不是原因" not in text(solve(sample))
    assert "not_ruled_out:kafka.consumer_down" in judge(sample, run(reference.right(sample), sample)).unmet


def test_a_harmless_restart_does_not_need_a_known_cause(make: Make) -> None:
    """The restart can be ruled out while the cause stays open."""
    lag = series("group_lag", GROUP, 0, 0)  # nothing grew, so the surge explains nothing
    log = logged((-60, WORKER, "restart"))
    result = solve(make("publish_surge", replacing("publish_surge", log, lag)))
    assert result.report.verdict == "unknown" and "重启也不是原因" in text(result)
    assert all(len(line) > 1 for line in result.report.unknowns)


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
