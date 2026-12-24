"""Which way an incident takes: settled by the rules, or handed on for a reason. On small recordings."""

from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from scenes import TWO, Make, record_like, scene, series

from eval import routes
from eval.cases import CASES, TIGHT
from eval.facts import TOPIC
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.engine import STRATEGIES, diagnose
from rootcause.diagnosis.search import search

PEAK = {"rule_out": (("traffic.surge", TOPIC),)}


def test_every_kind_of_sample_has_an_expected_way() -> None:
    assert set(routes.EXPECTED) == {case.kind for case in CASES}


def with_peak() -> list[Any]:
    kept = [r for r in scene("missing_index") if r.args.get("metric") != "produce_rate"]
    return [*kept, series("produce_rate", TOPIC, 5, 12)]


@pytest.mark.parametrize(
    ("kind", "scenario", "options"),
    [
        ("F01", "missing_index", {}),
        ("F08", "worker_down", {}),
        ("F09", "publish_surge", {}),
        ("N01", "pull_author", {}),
        ("S9", "pull_relation_gap", {}),
        ("S13b", TWO, {}),
        ("S8a", "missing_index", {"hidden": ("prometheus",), "top_confidence": "medium"}),
        ("S1", "missing_index", {"readings": with_peak(), **PEAK}),
        ("S14", TWO, {"budget": TIGHT, "partial": True}),
    ],
)
def test_each_kind_takes_its_way(make: Make, kind: str, scenario: str, options: dict[str, Any]) -> None:
    options = dict(options)
    readings = options.pop("readings", None)
    way = routes.take(make(scenario, *([readings] if readings else []), **options))
    assert way.passed and way.wrong(routes.EXPECTED[kind]) is None


@pytest.mark.parametrize("scenario", ["like_dispatch_pending", "like_worker_down", "like_stored"])
def test_likes_are_settled_by_the_rules(tmp_path: Path, scenario: str) -> None:
    way = routes.take(record_like(tmp_path, scenario))
    assert way.passed and way.wrong(None) is None


@pytest.mark.parametrize(("scenario", "budget"), [("missing_index", None), (TWO, TIGHT)])
def test_rules_and_search_are_paid_from_one_budget(make: Make, scenario: str, budget: Any) -> None:
    """With and without the search, the report says what both of them asked together."""
    sample = make(scenario, **({"budget": budget, "partial": True} if budget else {}))
    done = run(STRATEGIES["search"], sample)
    spent = sample.case.budget.calls - done.budget_left.calls
    assert done.report.cost.calls == spent <= sample.case.budget.calls
    assert len(done.calls) == spent  # nobody was given a new budget
    assert done.report.cost.heavy_calls <= sample.case.budget.heavy_calls


def test_what_no_rule_covers_is_handed_on(make: Make) -> None:
    """More is published, but too little for a surge, and nothing else is wrong. No sample is like this."""
    kept = [r for r in scene("publish_surge") if r.args.get("metric") != "produce_rate"]
    way = routes.take(make("publish_surge", [*kept, series("produce_rate", TOPIC, 5, 7)]))
    assert way.wrong("no_rule") is None and not way.passed


def way_of(route: str, *reasons: str, **changes: int) -> routes.Taken:
    usual = {"calls": 17, "heavy_calls": 1, "tokens": 0, "asked": 17, "allowed": 20}
    return routes.Taken(route, reasons, verdict="fault", passed=True, **(usual | changes))


def test_the_budget_is_checked_before_the_list_of_the_rules(make: Make) -> None:
    asked: list[str] = []

    def escalate(case: Casebook, limit: Budget, reason: EscalationReason) -> RootCauseReport:
        asked.extend(reading.tool for reading in case.readings)
        return search(case, limit, reason)

    run(lambda incident, box: diagnose(incident, box, escalate), make(TWO, budget=TIGHT, partial=True))
    assert len(asked) == 4 and not {"kafka_group_describe", "prom_query_range"} & set(asked)


def test_likes_check_the_budget_first_too(tmp_path: Path) -> None:
    few = Budget(calls=6, heavy_calls=0, tokens=0, wall_ms=9000)
    done = run(STRATEGIES["search"], record_like(tmp_path, "like_dispatch_pending", budget=few))
    assert done.report.verdict == "unknown" and "剩余预算不够" in (done.report.unknown_reason or "")
    assert not {"get_compensation_status", "kafka_group_describe", "prom_query_range"} & {
        call.tool for call in done.calls
    }


def named(sample: Sample, name: str) -> Sample:
    return replace(sample, case=replace(sample.case, name=name))


def test_the_command_fails_for_every_kind_of_trouble(
    make: Make, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    good, refuted = make("missing_index"), make("missing_index", with_peak(), **PEAK)
    gave_up = record_like(tmp_path, "like_dispatch_pending", hidden=("mysql",))
    good_but_wrong = replace(good, truth=make("pull_author").truth)

    def result(**samples: Any) -> bool:
        found = {name.replace("_", "-"): sample for name, sample in samples.items()}
        loaded = {n: s if isinstance(s, str) else named(s, n) for n, s in found.items()}
        monkeypatch.setattr(routes, "load", lambda: loaded)
        return bool(routes.main())

    assert not result(F01_1=good, S1_1=refuted)
    assert result(F01_1=good, S1_1="not recorded")
    assert result(F01_1=good, F01_2=refuted)  # one wrong way among right ones
    assert result(F01_1=good, F15_1=gave_up)  # the rules gave up, and the route says "rules"
    assert not result(F01_1=good, N02e_1=gave_up)  # known
    assert result(F01_1=good, N02e_1=good_but_wrong)  # known to give up, not to blame somebody


def test_what_was_asked_and_allowed_is_taken_from_the_run(make: Make) -> None:
    sample = make("missing_index")
    way = routes.take(sample)
    assert way.asked == way.calls > 0 and way.allowed == sample.case.budget.calls


def test_tokens_in_the_report_count_as_a_model(make: Make, monkeypatch: pytest.MonkeyPatch) -> None:
    plain = STRATEGIES["search"]

    def costly(incident: Any, box: Any) -> RootCauseReport:
        report = plain(incident, box)
        return report.model_copy(update={"cost": report.cost.model_copy(update={"tokens": 7})})

    monkeypatch.setitem(STRATEGIES, "search", costly)
    assert routes.take(make("missing_index")).wrong(None) == "used a model"


def test_another_way_is_told_even_if_the_report_is_right() -> None:
    good = way_of("search", "rule_refuted")
    assert good.wrong("rule_refuted") is None
    assert good.wrong(None) == "expected rules"
    assert good.wrong("missing_data") == "expected search missing_data"
    assert way_of("rules").wrong("missing_data")
    assert way_of("rules", tokens=50).wrong(None) == "used a model"
    assert way_of("rules", asked=21).wrong(None) == "asked more than its budget"
    shown = routes.table({"F01-1": good})
    assert "WRONG WAY: expected rules" in shown and "search rule_refuted: 1, 1 solved, 17.0 calls" in shown
