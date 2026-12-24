"""Judging and diagnosing a like that is missing from the user's list, on small recordings."""

from dataclasses import replace
from typing import Any

import pytest
from scenes import (
    CUTOFF,
    LIKE_CAUSES,
    LIKE_VERDICTS,
    Make,
    at,
    likes,
    reading,
    series,
    waiting,
    writers,
)

from eval import reference
from eval.facts import LIKE_GROUP, LIKE_RULES, WORKER
from eval.oracle import judge
from eval.runner import run
from eval.samples import Sample, TooEarly, earlier
from lab.experiment import LIKE_EVIDENCE
from rootcause.contracts.base import Budget, TimeWindow
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.incident import Incident, Subject
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis.engine import diagnose
from rootcause.diagnosis.search import search
from rootcause.tools.toolbox import Toolbox

SCENARIOS = [*LIKE_CAUSES, *LIKE_VERDICTS]
DISPATCH, WORKER_DOWN = "like.dispatch_pending", "kafka.consumer_down"


def solve(sample: Sample) -> RootCauseReport:
    return run(lambda incident, box: diagnose(incident, box, search), sample).report


def samples(metric: str, target: str, *last: float) -> SnapshotReading:
    """Ends with these values. Everything before them was fine."""
    fine = 1 if metric == "service_up" else 0
    values = [fine] * (13 - len(last)) + [*last]
    found = series(metric, target, 0, 0)
    points = [{"at": at(5 * i).isoformat(), "value": v} for i, v in enumerate(values)]
    return found.model_copy(update={"data": {"metric": metric, "target": target, "samples": points}})


# ---- the oracle ----


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_right_reports_pass_and_every_mistake_is_caught(make_like: Make, scenario: str) -> None:
    assert list(reference.problems(make_like(scenario))) == []


def test_the_rules_are_those_of_the_ground_truth() -> None:
    names = {"like_dispatch_pending": DISPATCH, "worker_down": WORKER_DOWN}
    assert names.keys() == LIKE_EVIDENCE.keys() and set(names.values()) == LIKE_RULES.keys()
    for scenario, kind in names.items():
        rule, told = LIKE_RULES[kind], LIKE_EVIDENCE[scenario]
        assert [set(checks) for checks in rule.accepted] == [set(c) for c in told["accepted"]]
        assert [set(checks) for checks in rule.excludes] == [set(c) for c in told["refutes_alternatives"]]


@pytest.mark.parametrize("seconds", [0, 61])
def test_whoever_observes_has_to_look_again_soon(make_like: Make, seconds: int) -> None:
    sample = make_like("like_on_its_way")
    good = run(reference.right(sample), sample)
    late = reference._with(good, recheck_at=at(CUTOFF + seconds))
    assert judge(sample, good).correct
    assert judge(sample, late).failures == ("useless_recheck",)


@pytest.mark.parametrize(
    ("scenario", "weaker"),
    [
        ("like_dispatch_pending", waiting(6, since=58)),
        ("like_worker_down", writers(0)),
        ("like_worker_down", samples("service_up", WORKER, 0)),
        ("like_stored", likes(10, True, counter=9)),
        ("like_stored", likes(9, True)),
        ("like_on_its_way", waiting(6)),
        ("like_on_its_way", samples("service_up", WORKER, 0, 0, 0)),
        ("like_on_its_way", samples("group_lag", LIKE_GROUP, 1, 1, 1)),
    ],
)
def test_evidence_that_fits_something_else_too_is_not_enough(
    make_like: Make, scenario: str, weaker: SnapshotReading
) -> None:
    sample = make_like(scenario, weaker)
    kind = LIKE_CAUSES[scenario][0] if scenario in LIKE_CAUSES else LIKE_VERDICTS[scenario]
    # For the worker, a member count from the metrics would be proof of its own.
    assert judge(sample, run(reference.right(sample), sample)).failures == (f"insufficient_evidence:{kind}",)


def without_samples(found: SnapshotReading, *seconds: float) -> SnapshotReading:
    assert found.data
    gone = {at(s).isoformat() for s in seconds}
    kept = [s for s in found.data["samples"] if s["at"] not in gone]
    return found.model_copy(update={"data": found.data | {"samples": kept}})


@pytest.mark.parametrize("lost", [50, 55, 60])
def test_a_lost_sample_proves_nothing(make_like: Make, lost: float) -> None:
    down = make_like("like_worker_down", without_samples(samples("service_up", WORKER, 0, 0, 0), lost))
    waits = make_like("like_on_its_way", without_samples(samples("service_up", WORKER), lost))
    for sample in (down, waits):
        [failure] = judge(sample, run(reference.right(sample), sample)).failures
        assert failure.startswith("insufficient_evidence")
        assert solve(sample).verdict == "unknown"


def by_members(incident: Incident, box: Toolbox) -> RootCauseReport:
    """Leaves Kafka itself out."""
    work = reference._like_path(incident, box)
    window = incident.window.model_dump(mode="json")
    series = {"metric": "group_members", "target": LIKE_GROUP, "window": window, "step_seconds": 5}
    work.ask("members", "prom_query_range", **series)
    return reference._fault(work, WORKER_DOWN, WORKER, list(work.ids.values()))


def test_the_metrics_have_to_show_what_waits_for_the_worker(make_like: Make) -> None:
    for lag, enough in ((0, False), (9, True)):
        sample = make_like("like_worker_down", samples("group_lag", LIKE_GROUP, lag), hidden=("kafka",))
        assert judge(sample, run(by_members, sample)).correct is enough


@pytest.mark.parametrize("scenario", [*LIKE_CAUSES, "like_on_its_way"])
def test_an_old_look_does_not_show_that_the_like_is_still_missing(make_like: Make, scenario: str) -> None:
    sample = make_like(scenario)
    old = tuple(
        r.model_copy(update={"observed_at": at(CUTOFF - 10)}) if r.tool == "get_like_consistency" else r
        for r in sample.snapshot.readings
    )
    sample = replace(sample, snapshot=replace(sample.snapshot, readings=old))
    [failure] = judge(sample, run(reference.right(sample), sample)).failures
    assert failure.startswith("insufficient_evidence")
    assert solve(sample).verdict == "unknown"


def test_a_new_like_that_waits_to_be_sent_may_still_be_in_time(make_like: Make) -> None:
    sample = make_like("like_on_its_way", waiting(1, since=58))
    assert judge(sample, run(reference.right(sample), sample)).correct


def test_what_waits_may_have_been_withdrawn_since(make_like: Make) -> None:
    """Liked, taken back, liked again: only the first like still waits to be sent."""
    readings = [likes(viewer_stored_at=at(50).isoformat()), waiting(1, since=30)]
    assert solve(make_like("like_dispatch_pending", *readings)).verdict == "observing"
    refused = make_like("like_dispatch_pending", *readings)
    assert not judge(refused, run(reference.right(refused), refused)).correct
    down = make_like("like_worker_down", *readings)
    [claim] = solve(down).root_causes
    assert (claim.type, claim.confidence) == (WORKER_DOWN, "medium")
    judged = judge(down, run(reference.right(down), down))
    assert judged.correct and judged.excluded == (0, 1)  # nothing shows that the new like got to Kafka


def test_a_report_about_another_path_is_wrong(make_like: Make) -> None:
    sample = make_like("like_stored")
    good = run(reference.right(sample), sample)
    assert judge(sample, reference._with(good, business_path="B1")).failures == ("wrong_business_path",)


def test_an_earlier_look_knows_nothing_of_later(make_like: Make) -> None:
    later = reading("get_compensation_status", {"video_id": "3"}, 62, {"pending": 9})
    recorded = make_like("like_on_its_way").snapshot
    recorded = replace(recorded, readings=(*recorded.readings, later))
    seen = earlier(recorded, at(61.5))
    assert later not in seen.readings and len(seen.readings) == len(recorded.readings) - 1
    assert seen.manifest.as_of == at(61.5) and seen.incident.window.end == at(60)
    with pytest.raises(ValueError, match="ends before"):
        earlier(recorded, at(CUTOFF + 1))
    assert seen.manifest.snapshot_id == seen.incident.snapshot_id != recorded.manifest.snapshot_id
    assert len(seen.manifest.snapshot_id) == len(recorded.manifest.snapshot_id)  # it looks like any other
    rest = tuple(r for r in recorded.readings if r.args.get("metric") != "group_lag")
    holed = without_samples(samples("group_lag", LIKE_GROUP), 55)
    for few in (rest, (*rest, holed)):
        with pytest.raises(TooEarly):
            earlier(replace(recorded, readings=few), at(61.5))
    # The window ends with the samples, not with the question.
    cut = without_samples(samples("group_lag", LIKE_GROUP), 60)
    assert earlier(replace(recorded, readings=(*rest, cut)), at(61.5)).incident.window.end == at(55)


# ---- the rules ----


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_the_rules_tell_them_apart(make_like: Make, scenario: str) -> None:
    sample = make_like(scenario)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    verdict = judge(sample, result)
    # One of them is for the timeline, four for the logs, and four for the other path of a stopped worker.
    assert verdict.passed and result.report.route == "rules" and verdict.calls <= 15
    assert result.report.business_path == "B2"
    assert all(claim.confidence == "high" for claim in result.report.root_causes)


@pytest.mark.parametrize(
    ("replaced", "verdict"),
    [
        # Down for as long as a restart takes, and for longer.
        ([writers(0, 5), samples("service_up", WORKER, 0, 0)], "observing"),
        ([writers(0, 5), samples("service_up", WORKER, 0, 0, 0)], "fault"),
        # Gone, but nothing was sent to it: something else keeps this like.
        ([writers(0), samples("service_up", WORKER, 0, 0, 0)], "unknown"),
        # Gone since a moment ago, which the metrics do not show yet, and for longer although the worker runs.
        ([writers(0, 5)], "observing"),
        ([writers(0, 5), samples("group_lag", LIKE_GROUP, 1, 3, 5)], "unknown"),
        ([writers(1, 5), samples("group_lag", LIKE_GROUP, 3, 4)], "observing"),
        ([writers(1, 5), samples("group_lag", LIKE_GROUP, 2, 3, 4)], "unknown"),
        ([waiting(6, since=51)], "observing"),
        ([waiting(6, since=50)], "fault"),
    ],
)
def test_only_what_lasts_is_a_fault(make_like: Make, replaced: list[Any], verdict: str) -> None:
    report = solve(make_like("like_on_its_way", *replaced))
    assert report.verdict == verdict
    assert report.recheck_at == (at(CUTOFF + 10) if verdict == "observing" else None)


def test_the_likes_of_others_that_wait_say_nothing_about_this_one(make_like: Make) -> None:
    others = waiting(5, own=False)
    assert solve(make_like("like_dispatch_pending", others)).verdict == "observing"  # it may be on its way
    [claim] = solve(make_like("like_worker_down", others)).root_causes
    assert (claim.type, claim.confidence) == (WORKER_DOWN, "high")
    for scenario in ("like_dispatch_pending", "like_worker_down"):
        sample = make_like(scenario, others)
        assert judge(sample, run(reference.right(sample), sample)).correct is (scenario == "like_worker_down")


def test_both_faults_at_once_are_both_reported(make_like: Make) -> None:
    # The queue was still empty a few seconds ago.
    report = solve(make_like("like_worker_down", waiting(6), samples("group_lag", LIKE_GROUP, 0, 0, 50)))
    assert any("两个故障同时存在" in text for text in report.unknowns)
    # Nobody knows which of the two keeps the like of this user.
    assert {(claim.type, claim.confidence) for claim in report.root_causes} == {
        (DISPATCH, "medium"),
        (WORKER_DOWN, "medium"),
    }


@pytest.mark.parametrize(
    "found",
    [
        likes(viewer_cached=None),  # the shard of the viewer is not loaded
        likes(viewer_cached=False),  # in neither of the two
        likes(6, True),  # theirs is stored, others are not
        likes(10, True, counter=9),
    ],
)
def test_what_no_rule_covers_stays_unknown(make_like: Make, found: SnapshotReading) -> None:
    assert solve(make_like("like_stored", found)).verdict == "unknown"


def test_a_shard_that_was_never_loaded_is_no_difference(make_like: Make) -> None:
    aside = likes(8, True, viewer_cached=None, cached=8)
    assert aside.data
    aside = aside.model_copy(update={"data": aside.data | {"stored": 10, "counter": 10}})
    sample = make_like("like_stored", aside)
    assert judge(sample, run(lambda incident, box: diagnose(incident, box), sample)).passed


def test_a_deleted_video_has_no_likes_to_show(make_like: Make) -> None:
    gone = {"exists": True, "author_id": "2", "status": "PUBLISHED", "deleted_at": at(50).isoformat()}
    report = solve(make_like("like_worker_down", reading("get_video_state", {"video_id": "3"}, 60, gone)))
    assert report.verdict == "unknown"


@pytest.mark.parametrize("hidden", ["prometheus", "mysql"])
def test_without_a_source_nothing_is_called_harmless(make_like: Make, hidden: str) -> None:
    assert solve(make_like("like_on_its_way", hidden=(hidden,))).verdict == "unknown"
    report = solve(make_like("like_worker_down", hidden=(hidden,)))
    assert report.verdict == "unknown" and any(hidden in text for text in report.unknowns)


def test_the_metrics_stand_in_for_kafka(make_like: Make) -> None:
    waits, down = (make_like(name, hidden=("kafka",)) for name in ("like_on_its_way", "like_worker_down"))
    assert solve(waits).verdict == "observing"
    [claim] = solve(down).root_causes
    assert (claim.type, claim.confidence) == (WORKER_DOWN, "medium")
    for sample in (waits, down):
        result = run(lambda incident, box: diagnose(incident, box), sample)
        assert result.report.unknowns[0] == "数据源 kafka 不可用"
        judged = judge(replace(sample, case=replace(sample.case, top_confidence="medium")), result)
        assert judged.passed  # which includes evidence that Kafka did not answer


def test_the_last_member_count_is_what_counts(make_like: Make) -> None:
    left = samples("group_members", LIKE_GROUP, 1, 0, 0)
    sample = make_like("like_worker_down", left, hidden=("kafka",))
    result = run(lambda incident, box: diagnose(incident, box), sample)
    assert judge(sample, result).correct


@pytest.mark.parametrize(
    ("scenario", "verdict"), [("like_worker_down", "fault"), ("like_on_its_way", "observing")]
)
def test_a_question_without_an_answer_is_cited(make_like: Make, scenario: str, verdict: str) -> None:
    """Kafka was not down, the group is just not in the recording."""
    sample = make_like(scenario)
    rest = tuple(r for r in sample.snapshot.readings if r.tool != "kafka_group_describe")
    result = run(
        lambda incident, box: diagnose(incident, box),
        replace(sample, snapshot=replace(sample.snapshot, readings=rest)),
    )
    gap = next(e.evidence_id for e in result.evidence if not e.complete)  # the later one is about videos
    assert result.report.verdict == verdict and gap in result.report.finding_evidence_ids


@pytest.mark.parametrize(
    ("scenario", "verdict"), [("like_dispatch_pending", "fault"), ("like_worker_down", "unknown")]
)
def test_a_window_between_two_samples_has_no_metrics(make_like: Make, scenario: str, verdict: str) -> None:
    sample = make_like(scenario)
    window = TimeWindow(start=at(56), end=at(57))
    incident = sample.snapshot.incident.model_copy(update={"window": window, "observed_at": at(57)})
    assert solve(replace(sample, snapshot=replace(sample.snapshot, incident=incident))).verdict == verdict


def test_a_complaint_without_a_user_is_about_the_video(make_like: Make) -> None:
    def about(scenario: str, **changes: Any) -> RootCauseReport:
        sample = make_like(scenario)
        nobody = sample.snapshot.incident.model_copy(update={"subject": Subject(video_id="3")})
        counts = {"loaded_shards": 7, "cached": 10, "stored_in_loaded": 4, "stored": 4, "counter": 4}
        whole = reading("get_like_consistency", {"video_id": "3"}, 60, counts | changes)
        found = (*sample.snapshot.readings, whole)
        return solve(replace(sample, snapshot=replace(sample.snapshot, incident=nobody, readings=found)))

    assert about("like_worker_down").verdict == "fault"
    stored = about("like_stored", stored_in_loaded=10, stored=10, counter=10)
    assert stored.verdict == "normal" and "已经落库" not in stored.finding
    nothing = {"loaded_shards": 0, "cached": 0, "stored_in_loaded": 0, "stored": 0, "counter": None}
    assert about("like_stored", **nothing).verdict == "unknown"
    fewer = about("like_stored", cached=9, stored_in_loaded=10, stored=10, counter=10)
    assert fewer.verdict == "unknown" and "投诉" not in f"{fewer.unknown_reason}{fewer.impact.summary}"


def test_a_series_that_ends_early_shows_no_outage(make_like: Make) -> None:
    down = samples("service_up", WORKER, 0, 0, 0)
    assert down.data
    cut = down.model_copy(update={"data": down.data | {"samples": down.data["samples"][:-1]}})
    assert solve(make_like("like_worker_down", cut)).verdict == "unknown"


def test_with_few_queries_the_rules_do_not_even_start(make_like: Make) -> None:
    for calls, asked, verdict in ((6, 3, "unknown"), (7, 7, "fault")):  # the third asks for the changes
        budget = Budget(calls=calls, heavy_calls=0, tokens=0, wall_ms=120_000)
        sample = make_like("like_worker_down", budget=budget, hidden=("kafka",))
        result = run(lambda incident, box: diagnose(incident, box), sample)
        assert (judge(sample, result).calls, result.report.verdict) == (asked, verdict)
