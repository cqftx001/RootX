"""Which way an incident takes: settled by the rules, or handed on for a reason. On small recordings."""

from pathlib import Path
from typing import Any

import pytest
from scenes import TWO, Make, record_like, scene, series

from eval import routes
from eval.cases import CASES, TIGHT
from eval.facts import TOPIC
from eval.runner import run
from rootcause.diagnosis.engine import STRATEGIES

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
    assert done.report.cost.heavy_calls <= sample.case.budget.heavy_calls


def test_what_no_rule_covers_is_handed_on(make: Make) -> None:
    """More is published, but too little for a surge, and nothing else is wrong. No sample is like this."""
    kept = [r for r in scene("publish_surge") if r.args.get("metric") != "produce_rate"]
    way = routes.take(make("publish_surge", [*kept, series("produce_rate", TOPIC, 5, 7)]))
    assert way.wrong("no_rule") is None and not way.passed


def test_another_way_is_told_even_if_the_report_is_right() -> None:
    good = routes.Taken("search", ("rule_refuted",), 17, 1, 0, True)
    assert good.wrong("rule_refuted") is None
    assert good.wrong(None) == "expected rules"
    assert good.wrong("missing_data") == "expected search missing_data"
    assert routes.Taken("rules", (), 9, 0, 0, True).wrong("missing_data")
    assert routes.Taken("rules", (), 9, 0, 50, True).wrong(None) == "used a model"
    shown = routes.table({"F01-1": good})
    assert "WRONG WAY: expected rules" in shown and "search rule_refuted: 1, 1 solved, 17.0 calls" in shown
