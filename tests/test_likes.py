"""Judging and diagnosing a like that is missing from the user's list, on small recordings."""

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
from eval.samples import Sample, earlier
from lab.experiment import LIKE_EVIDENCE
from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis.engine import diagnose
from rootcause.diagnosis.search import search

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


def test_an_earlier_look_knows_nothing_of_later(make_like: Make) -> None:
    later = reading("get_compensation_status", {"video_id": "3"}, 62, {"pending": 9})
    recorded = make_like("like_on_its_way").snapshot
    recorded = recorded.__class__(
        recorded.manifest, recorded.incident, recorded.scope, (*recorded.readings, later)
    )
    seen = earlier(recorded, at(61.5))
    assert later not in seen.readings and len(seen.readings) == len(recorded.readings) - 1
    assert seen.manifest.as_of == at(61.5) and seen.incident.window.end == at(60)
    with pytest.raises(ValueError, match="ends before"):
        earlier(recorded, at(CUTOFF + 1))


# ---- the rules ----


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_the_rules_tell_them_apart(make_like: Make, scenario: str) -> None:
    sample = make_like(scenario)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    verdict = judge(sample, result)
    assert verdict.passed and result.report.route == "rules" and verdict.calls <= 6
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
        # The worker runs and does not consume.
        ([writers(0, 5)], "unknown"),
        ([writers(1, 5), samples("group_lag", LIKE_GROUP, 3, 4)], "observing"),
        ([writers(1, 5), samples("group_lag", LIKE_GROUP, 2, 3, 4)], "unknown"),
        ([waiting(6, since=51)], "observing"),
        ([waiting(6, since=50)], "fault"),
    ],
)
def test_only_what_lasts_is_a_fault(make_like: Make, replaced: list[Any], verdict: str) -> None:
    report = solve(make_like("like_on_its_way", *replaced))
    assert report.verdict == verdict
    assert report.recheck_at == (at(70) if verdict == "observing" else None)


def test_a_like_that_may_be_stuck_elsewhere_makes_the_cause_less_sure(make_like: Make) -> None:
    [claim] = solve(make_like("like_dispatch_pending", waiting(5))).root_causes
    assert (claim.type, claim.confidence) == (DISPATCH, "medium")


def test_both_faults_at_once_are_both_reported(make_like: Make) -> None:
    report = solve(make_like("like_worker_down", waiting(6)))
    assert {claim.type for claim in report.root_causes} == {DISPATCH, WORKER_DOWN}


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
    assert solve(make_like("like_stored", aside)).verdict == "normal"


def test_a_deleted_video_has_no_likes_to_show(make_like: Make) -> None:
    gone = {"exists": True, "author_id": "2", "status": "PUBLISHED", "deleted_at": at(50).isoformat()}
    report = solve(make_like("like_worker_down", reading("get_video_state", {"video_id": "3"}, 60, gone)))
    assert report.verdict == "unknown"


@pytest.mark.parametrize("hidden", ["prometheus", "mysql", "kafka"])
def test_without_a_source_nothing_is_called_harmless(make_like: Make, hidden: str) -> None:
    assert solve(make_like("like_on_its_way", hidden=(hidden,))).verdict == "unknown"
    report = solve(make_like("like_worker_down", hidden=(hidden,)))
    assert report.verdict == "unknown" and any(hidden in text for text in report.unknowns)


def test_a_series_that_ends_early_shows_no_outage(make_like: Make) -> None:
    down = samples("service_up", WORKER, 0, 0, 0)
    assert down.data
    cut = down.model_copy(update={"data": down.data | {"samples": down.data["samples"][:-1]}})
    assert solve(make_like("like_worker_down", cut)).verdict == "unknown"


def test_with_few_queries_the_rules_do_not_even_start(make_like: Make) -> None:
    few = Budget(calls=5, heavy_calls=0, tokens=0, wall_ms=120_000)
    sample = make_like("like_worker_down", budget=few)
    result = run(lambda incident, box: diagnose(incident, box), sample)
    assert result.report.verdict == "unknown" and judge(sample, result).calls == 2
