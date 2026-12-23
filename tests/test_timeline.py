"""The timeline shows when things happened, as exactly as the evidence allows, and never decides anything."""

from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from eval import reference
from eval.facts import GROUP, LIKE_GROUP, TOPIC, WORKER
from eval.oracle import judge
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.base import Budget
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis import timeline
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.verify import HYPOTHESES, LIKE_HYPOTHESES, verify
from rootcause.render import as_text
from rootcause.tools import models as m
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.live import promql
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox
from tests.scenes import at, changed, fan_out, reading, record, record_like, scene

ROOMY = Budget(calls=30, heavy_calls=2, tokens=0, wall_ms=60_000)
type Make = Callable[..., Sample]


@pytest.fixture
def make(tmp_path: Path) -> Make:
    return lambda *args, **kwargs: record(tmp_path, *args, **kwargs)


def samples(metric: str, target: str, value: Callable[[int], float | None]) -> SnapshotReading:
    window = {"start": at(0).isoformat(), "end": at(60).isoformat()}
    args = {"metric": metric, "target": target, "window": window, "step_seconds": 5}
    shown = [{"at": at(t).isoformat(), "value": v} for t in range(0, 61, 5) if (v := value(t)) is not None]
    return reading("prom_query_range", args, 61, {"metric": metric, "target": target, "samples": shown})


def with_series(scenario: str, *new: SnapshotReading) -> list[SnapshotReading]:
    def key(r: SnapshotReading) -> tuple[Any, ...]:
        return r.tool, r.args.get("metric"), r.args.get("target")

    replaced = {key(r) for r in new}
    return [*(r for r in scene(scenario) if key(r) not in replaced), *new]


def casebook(sample: Sample, budget: Budget = ROOMY) -> Casebook:
    recorded = sample.snapshot
    box = Toolbox(
        run_id="t",
        scope=recorded.scope,
        window=recorded.incident.window,
        baseline=recorded.incident.baseline,
        budget=BudgetMeter(budget, clock=lambda: 0.0),
        backend=ReplayBackend(recorded),
    )
    return Casebook(recorded.incident, box)


def onset_of(sample: Sample, metric: str, target: str, baseline: bool = True) -> timeline.Onset | None:
    case, incident = casebook(sample), sample.snapshot.incident
    for window in (incident.baseline, incident.window)[0 if baseline else 1 :]:
        case.ask("prom_query_range", metric=metric, target=target, window=window, step_seconds=5)
    return next((o for o in timeline.onsets(case) if o.metric == metric), None)


# ---- where an anomaly begins ----


def test_an_onset_lies_between_two_samples(make: Make) -> None:
    down = samples("service_up", WORKER, lambda t: float(t < 45))
    onset = onset_of(make("worker_down", with_series("worker_down", down)), "service_up", WORKER)
    assert onset and (onset.after, onset.at) == (at(40 - m.SCRAPE_SECONDS), at(45))


def test_nobody_knows_when_it_began_if_it_was_always_there(make: Make) -> None:
    down = samples("service_up", WORKER, lambda t: 0.0)
    sample = make("worker_down", with_series("worker_down", down))
    onset = onset_of(sample, "service_up", WORKER)
    assert onset and onset.after is None and onset.at == at(0)


@pytest.mark.parametrize("value", [lambda t: float(t != 45), lambda t: float(t < 55)])
def test_what_is_over_or_short_is_no_anomaly(make: Make, value: Callable[[int], float]) -> None:
    sample = make("worker_down", with_series("worker_down", samples("service_up", WORKER, value)))
    assert onset_of(sample, "service_up", WORKER) is None


def test_nothing_is_said_about_a_gap(make: Make) -> None:
    """It may have been down since 35, or come back in between."""
    holes = samples("service_up", WORKER, lambda t: None if t == 40 else float(t < 35))
    onset = onset_of(make("worker_down", with_series("worker_down", holes)), "service_up", WORKER)
    assert onset and onset.after is None and onset.at == at(45)


def test_a_rate_looks_back(make: Make) -> None:
    slow = samples("consume_rate", GROUP, lambda t: 5.0 if t < 45 else 1.0)
    onset = onset_of(make("missing_index", with_series("missing_index", slow)), "consume_rate", GROUP)
    assert onset and onset.at == at(45) and onset.after == at(40 - m.RATE_SECONDS - m.SCRAPE_SECONDS)
    for metric in m.RATES:
        assert f"[{m.RATE_SECONDS}s" in promql(metric, GROUP if metric == "consume_rate" else TOPIC)


def onset(metric: str, after: float | None, by: float) -> timeline.Onset:
    return timeline.Onset(metric, metric, metric, at(by), None if after is None else at(after), ("e",))


def test_a_blurred_onset_counts_only_if_it_came_first() -> None:
    lag, rate = onset("group_lag", 40, 45), onset("consume_rate", 5, 50)
    assert timeline.first([lag, rate]) == lag
    early = onset("consume_rate", -10, 20)
    assert timeline.first([early, lag]) == early
    assert timeline.first([rate]) == rate and timeline.first([]) is None
    always = onset("service_up", None, 30)
    assert timeline.first([always, lag]).after is None


@pytest.mark.parametrize(("changed_at", "relation"), [(39, "before"), (43, "unclear"), (46, "after")])
def test_a_change_is_placed_by_its_time(changed_at: float, relation: str) -> None:
    assert timeline.relation(at(changed_at), onset("group_lag", 40, 45)) == relation


def test_a_change_without_an_anomaly_has_no_relation() -> None:
    assert timeline.relation(at(1), None) is None
    assert timeline.relation(at(1), onset("service_up", None, 30)) == "unclear"


# ---- it explains, and never decides ----


@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize("scenario", ["missing_index", "worker_down", "publish_surge", "pull_relation_gap"])
def test_the_timeline_changes_no_conclusion(
    make: Make, monkeypatch: pytest.MonkeyPatch, scenario: str, strategy: str
) -> None:
    sample = make(scenario, [*(r for r in scene(scenario) if r.tool != "change_log"), changed(-600, 50)])
    told = run(STRATEGIES[strategy], sample).report
    monkeypatch.setattr(timeline, "gather", lambda case: None)
    monkeypatch.setattr(timeline, "events", lambda case: [])
    silent = run(STRATEGIES[strategy], sample).report
    parts = {"verdict", "finding", "root_causes", "candidates", "ruled_out", "route"}
    cited = {"root_causes": {"__all__": {"evidence_ids"}}, "ruled_out": {"__all__": {"evidence_ids"}}}
    kept = [report.model_dump(include=parts, exclude=cited) for report in (told, silent)]  # ids name the run
    assert kept[0] == kept[1] and told.timeline and not silent.timeline


def test_a_later_change_is_never_a_cause(make: Make) -> None:
    sample = make(
        "worker_down", [*(r for r in scene("worker_down") if r.tool != "change_log"), changed(-600, 50)]
    )
    result = run(STRATEGIES["search"], sample)
    changes = [e for e in result.report.timeline if e.kind == "change"]
    assert [(e.at, e.relation) for e in changes] == [(at(-600), "before"), (at(50), "after")]
    cited = {i for claim in result.report.root_causes for i in claim.evidence_ids}
    assert not cited & {i for e in changes for i in e.evidence_ids}
    assert judge(sample, result).passed
    text = as_text(result.report, {e.evidence_id: e for e in result.evidence})
    assert "10:00:50 变更 streamhub-web，deploy：static files（在异常开始之后，不是它的原因）" in text


def test_changes_alone_confirm_nothing(make: Make) -> None:
    case = casebook(make("missing_index"))
    case.ask("change_log", minutes=60)
    assert {verify(kind, case).status for kind in HYPOTHESES} == {"open"}


def test_the_last_query_is_not_spent_twice(make: Make) -> None:
    """The conclusion comes first. What is left of the budget goes into the timeline."""
    sample = make("worker_down")
    needed = run(STRATEGIES["fixed"], sample).report.cost.calls
    for calls in range(needed - 4, needed + 1):
        tight = make("worker_down", budget=Budget(calls=calls, heavy_calls=1, tokens=0, wall_ms=60_000))
        result = run(STRATEGIES["fixed"], tight)
        assert result.report.cost.calls <= calls and result.report.timeline


def test_an_unknown_history_of_changes_is_said(make: Make) -> None:
    sample = make("worker_down", [r for r in scene("worker_down") if r.tool != "change_log"])
    report = run(STRATEGIES["search"], sample).report
    assert report.verdict == "fault" and any("变更记录" in text for text in report.unknowns)


def test_a_cause_that_came_too_late_leaves_a_question(make: Make) -> None:
    """The video came out at 32 and was due at 37."""
    video = {"exists": True, "author_id": "2", "status": "PUBLISHED", "published_at": at(32).isoformat()}
    early = [reading("get_video_state", {"video_id": "3"}, 60, video), *fan_out(0, 60, published=32)]
    rest = [r for r in scene("worker_down") if r.tool != "get_video_state"]
    for stopped, open_question in ((50, True), (35, False)):
        down = samples("service_up", WORKER, lambda t, stopped=stopped: float(t < stopped))
        kept = [r for r in rest if r.args.get("metric") != "service_up"]
        report = run(STRATEGIES["search"], make("worker_down", [*kept, *early, down])).report
        assert report.root_causes and any("一开始" in t for t in report.unknowns) is open_question


# ---- the evidence behind a cause ----


@pytest.mark.parametrize("known", [HYPOTHESES, LIKE_HYPOTHESES])
def test_missing_evidence_refutes_nothing(tmp_path: Path, known: dict[str, Any]) -> None:
    empty = (
        record_like(tmp_path, "like_stored") if known is LIKE_HYPOTHESES else record(tmp_path, "worker_down")
    )
    for kind in known:
        verdict = verify(kind, casebook(empty))
        assert verdict.status == "open" and not verdict.evidence_ids


def test_the_same_fact_twice_counts_once(make: Make) -> None:
    """Asking again gives no second vote: neither for an open cause nor for a confirmed one."""
    sample = make("worker_down")
    case = casebook(sample)
    run_checks = STRATEGIES["search"](sample.snapshot.incident, case.tools)
    assert run_checks.root_causes
    s = sample.snapshot.incident.subject
    case.ask("get_video_state", video_id=s.video_id)
    before = verify("kafka.consumer_down", case)
    case.readings += case.readings * 3
    assert verify("kafka.consumer_down", case) == before


# ---- the oracle looks for itself ----


def test_a_misdated_event_is_caught(make: Make) -> None:
    sample = make(
        "worker_down", [*(r for r in scene("worker_down") if r.tool != "change_log"), changed(-600, 50)]
    )
    good = run(STRATEGIES["search"], sample)
    assert judge(sample, good).passed

    def broken(kind: str, **parts: Any) -> tuple[str, ...]:
        events = [e.model_dump() for e in good.report.timeline]
        wrong = next(e for e in reversed(events) if e["kind"] == kind)
        wrong |= parts
        events.sort(key=lambda e: e["at"])
        return judge(sample, reference._with(good, timeline=events)).violations

    moved: dict[str, datetime] = {"at": at(51)}
    assert broken("change", **moved) == ("unfounded_event:change",)
    assert broken("business", **moved) == ("unfounded_event:business",)
    assert "unfounded_event:anomaly" in broken("anomaly", **moved)
    assert broken("change", relation="before") == ("wrong_order",)


def test_likes_have_a_timeline_too(tmp_path: Path) -> None:
    sample = record_like(tmp_path, "like_worker_down")
    result = run(STRATEGIES["search"], sample)
    assert judge(sample, result).passed
    assert {e.subject for e in result.report.timeline if e.kind == "anomaly"} >= {WORKER, LIKE_GROUP}
