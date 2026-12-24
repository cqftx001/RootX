"""The timeline shows when things happened, as exactly as the evidence allows, and never decides anything."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from eval import reference
from eval.facts import GROUP, LIKE_GROUP, TOPIC, WORKER, Fact, Facts
from eval.oracle import judge
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.base import Budget, ErrorCode, TimeWindow
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis import timeline
from rootcause.diagnosis.casebook import Casebook, Reading
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.verify import HYPOTHESES, LIKE_HYPOTHESES, verify
from rootcause.render import as_text
from rootcause.tools import models as m
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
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


def test_nothing_is_guessed_about_a_gap(make: Make) -> None:
    """It may have been down since 35, or come back in between. It was up at 30."""
    holes = samples("service_up", WORKER, lambda t: None if t == 40 else float(t < 35))
    onset = onset_of(make("worker_down", with_series("worker_down", holes)), "service_up", WORKER)
    assert onset and (onset.after, onset.at) == (at(30 - m.SCRAPE_SECONDS), at(45))


def windows_apart(sample: Sample, before: list[tuple[int, float]], during: list[tuple[int, float]]) -> Any:
    """The onset for two windows with these samples, in seconds."""

    def read(points: list[tuple[int, float]]) -> Any:
        window = TimeWindow(start=at(points[0][0]), end=at(points[-1][0]))
        args = m.RangeArgs(metric="service_up", target=WORKER, window=window, step_seconds=5)
        shown = [m.Sample(at=at(t), value=v) for t, v in points]
        return Reading(
            "prom_query_range",
            args,
            m.Series(metric="service_up", target=WORKER, samples=shown),
            ("e",),
        )

    case = casebook(sample)
    pair = (read(before), read(during))
    return case, pair


def test_two_windows_are_one_series(make: Make, monkeypatch: pytest.MonkeyPatch) -> None:
    sample = make("worker_down")

    def onset(before: list[tuple[int, float]], during: list[tuple[int, float]]) -> timeline.Onset | None:
        case, pair = windows_apart(sample, before, during)
        monkeypatch.setattr(timeline.f, "series", lambda *args: pair)
        return next(iter(timeline._of(case, "service_up", WORKER, "down", lambda v: v == 0)), None)

    # The time between them is a gap like any other.
    apart = onset([(0, 1), (5, 0), (10, 0)], [(30, 0), (35, 0), (40, 0)])
    assert apart and (apart.after, apart.at) == (at(0 - m.SCRAPE_SECONDS), at(30))
    # A sample that is in both counts once.
    assert onset([(0, 1), (5, 1), (10, 0)], [(10, 0), (15, 0)]) is None


def test_an_anomaly_that_was_over_for_a_while_counts(make: Make) -> None:
    """Down from 30 to 40, up at 45, down again. A change at 39 came after the first time."""
    twice = samples("service_up", WORKER, lambda t: float(t < 30 or t == 45))
    kept = [r for r in with_series("worker_down", twice) if r.tool != "change_log"]
    sample = make("worker_down", [*kept, changed(39)])
    good = run(STRATEGIES["search"], sample)
    assert judge(sample, good).passed
    downs = [e for e in good.report.timeline if e.metric == "service_up"]
    assert [(e.at, e.until) for e in downs] == [(at(30), at(40)), (at(50), None)]
    [change] = [e for e in good.report.timeline if e.kind == "change"]
    assert change.relation == "after"
    text = as_text(good.report, {e.evidence_id: e for e in good.evidence})
    assert "worker 停止响应（streamhub-worker），至少持续到 10:00:40" in text
    rest = [e.model_dump() for e in good.report.timeline if e != downs[0]]
    assert "untold_event:anomaly" in judge(sample, reference._with(good, timeline=rest)).unmet


def test_a_rate_looks_back(make: Make) -> None:
    slow = samples("consume_rate", GROUP, lambda t: 5.0 if t < 45 else 1.0)
    onset = onset_of(make("missing_index", with_series("missing_index", slow)), "consume_rate", GROUP)
    assert onset and onset.at == at(45) and onset.after == at(40 - m.RATE_SECONDS - m.SCRAPE_SECONDS)
    for metric in m.RATES:
        assert f"[{m.RATE_SECONDS}s" in promql(metric, GROUP if metric == "consume_rate" else TOPIC)


def onset(metric: str, after: float | None, by: float) -> timeline.Onset:
    return timeline.Onset(metric, metric, metric, at(by), None if after is None else at(after), ("e",))


@pytest.mark.parametrize(
    ("changed_at", "relation"), [(4, "before"), (30, "unclear"), (43, "unclear"), (46, "after")]
)
def test_a_change_is_placed_by_all_signals(changed_at: float, relation: str) -> None:
    """A rate is blurred. What lies in its interval may have come after the anomaly began."""
    found = [onset("group_lag", 40, 45), onset("consume_rate", 5, 50)]
    assert timeline.relation(at(changed_at), found) == relation


def test_without_a_known_start_the_order_is_open() -> None:
    assert timeline.relation(at(1), []) == "unclear"
    assert timeline.relation(at(1), [onset("service_up", None, 30), onset("group_lag", 40, 45)]) == "unclear"


# ---- it explains, and never decides ----


@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize("scenario", ["missing_index", "worker_down", "publish_surge", "pull_relation_gap"])
def test_the_timeline_changes_no_conclusion(
    make: Make, monkeypatch: pytest.MonkeyPatch, scenario: str, strategy: str
) -> None:
    sample = make(scenario, [*(r for r in scene(scenario) if r.tool != "change_log"), changed(-600, 50)])
    told = run(STRATEGIES[strategy], sample).report
    monkeypatch.setattr(timeline, "gather", lambda case: None)
    monkeypatch.setattr(timeline, "events", lambda *args: [])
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
    assert "10:00:50 变更 streamhub-web，deploy：static files（晚于最早看到的异常）" in text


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


def retold(sample: Sample, good: Any, kind: str, **parts: Any) -> tuple[str, ...]:
    """What the oracle says if the last event of this kind is told differently."""
    events = [e.model_dump() for e in good.report.timeline]
    next(e for e in reversed(events) if e["kind"] == kind).update(parts)
    events.sort(key=lambda e: e["at"])
    return judge(sample, reference._with(good, timeline=events)).violations


def test_a_misdated_event_is_caught(make: Make) -> None:
    sample = make(
        "worker_down", [*(r for r in scene("worker_down") if r.tool != "change_log"), changed(-600, 50)]
    )
    good = run(STRATEGIES["search"], sample)
    assert judge(sample, good).passed
    assert retold(sample, good, "change", at=at(51)) == ("unfounded_event:change",)
    assert retold(sample, good, "business", at=at(51)) == ("unfounded_event:business",)
    assert retold(sample, good, "change", relation="before") == ("wrong_order",)
    assert retold(sample, good, "change", relation="unclear") == ()
    assert retold(sample, good, "change", relation=None) == ("no_order",)
    assert retold(sample, good, "change", subject="mysql") == ("unfounded_event:change",)
    assert retold(sample, good, "business", state="published") == ("unfounded_event:business",)
    twisted = "deploy：static files were not touched"
    assert retold(sample, good, "change", description=twisted) == ("unfounded_event:change",)
    assert retold(sample, good, "change", description="schema：index dropped") == ("unfounded_event:change",)
    assert retold(sample, good, "business", subject="video:4") == ("unfounded_event:business",)


def test_nothing_that_was_seen_is_kept_back(make: Make) -> None:
    kept = [r for r in scene("worker_down") if r.tool != "change_log"]
    sample = make("worker_down", [*kept, changed(*range(-589, -601, -1))])
    good = run(STRATEGIES["search"], sample)
    assert judge(sample, good).passed
    assert sum(e.kind == "change" for e in good.report.timeline) == timeline.MAX_CHANGES
    assert any("12 条变更" in text for text in good.report.unknowns)
    silent = judge(sample, reference._with(good, timeline=[]))
    assert {"untold_event:anomaly", "untold_event:change"} <= set(silent.unmet) and not silent.passed
    assert judge(sample, reference._with(good, omitted_changes=0)).unmet == ("untold_event:more_changes",)


def test_changes_at_the_same_moment_may_come_in_any_order(make: Make) -> None:
    kept = [r for r in scene("worker_down") if r.tool != "change_log"]
    entry = {"at": at(-600).isoformat(), "kind": "deploy", "summary": "static files"}
    many = {"changes": [entry | {"service": f"streamhub-{i % 7}"} for i in range(12)]}
    sample = make("worker_down", [*kept, reading("change_log", {"minutes": 120}, 55, many)])
    assert judge(sample, run(STRATEGIES["search"], sample)).passed


def test_a_few_samples_do_not_show_what_was_normal(make: Make) -> None:
    """Neither to the agent nor to the oracle, or they would disagree about the first anomaly."""
    sample = make("missing_index")
    case = casebook(sample)
    window = sample.snapshot.incident.baseline
    case.ask("prom_query_range", metric="consume_rate", target=GROUP, window=window, step_seconds=5)
    [seen] = case.readings
    for count, known in ((len(seen.data.samples), True), (1, False)):
        few = seen.data.model_copy(update={"samples": seen.data.samples[:count]})
        facts = Facts([Fact(seen.tool, seen.args, few, at(60))], sample.snapshot.incident, at(60), {})
        assert bool(facts.usual("consume_rate", GROUP)) is known


def test_an_interval_may_not_be_told_too_exactly(make: Make) -> None:
    down = samples("service_up", WORKER, lambda t: float(t < 35))
    kept = [r for r in with_series("worker_down", down) if r.tool != "change_log"]
    sample = make("worker_down", [*kept, changed(33)])
    good = run(STRATEGIES["search"], sample)
    assert judge(sample, good).passed
    [change] = [e for e in good.report.timeline if e.kind == "change"]
    assert change.relation == "unclear"
    assert retold(sample, good, "change", relation="before") == ("wrong_order",)
    events = [e.model_dump() for e in good.report.timeline if e.subject != WORKER]
    stop = next(e for e in good.report.timeline if e.subject == WORKER).model_dump()

    def told(**parts: Any) -> tuple[str, ...]:
        order = sorted([*events, stop | parts], key=lambda e: e["at"])
        return judge(sample, reference._with(good, timeline=order)).violations

    assert told() == told(after=at(10)) == told(after=None, open_start=True) == ()
    with pytest.raises(ValidationError):  # the time of a sample is not the exact start
        told(after=None)
    wrong = ("unfounded_event:anomaly",)
    assert told(at=at(45), after=at(44)) == told(after=at(33)) == told(subject=GROUP) == wrong


# ---- what it may cost ----


def test_a_slow_change_log_does_not_make_the_report_late(make: Make, monkeypatch: pytest.MonkeyPatch) -> None:
    now = [0.0]
    answer = ReplayBackend.run

    def slow(self: ReplayBackend, tool: str, args: Any, timeout: float) -> Any:
        if tool == "change_log":
            now[0] += timeout
            raise ToolFailure(ErrorCode.TIMEOUT, "too slow")
        now[0] += 1
        return answer(self, tool, args, timeout)

    monkeypatch.setattr(ReplayBackend, "run", slow)
    sample = make("worker_down")
    for wall in (60_000, 15_000):
        now[0] = 0.0
        recorded = sample.snapshot
        budget = Budget(calls=20, heavy_calls=2, tokens=0, wall_ms=wall)
        box = Toolbox(
            run_id="t",
            scope=recorded.scope,
            window=recorded.incident.window,
            baseline=recorded.incident.baseline,
            budget=BudgetMeter(budget, clock=lambda: now[0]),
            backend=ReplayBackend(recorded),
        )
        report = STRATEGIES["search"](recorded.incident, box)
        assert report.verdict == "fault" and report.cost.elapsed_ms < wall
        assert any("变更记录" in text for text in report.unknowns)


def test_every_report_looks_back(make: Make, tmp_path: Path) -> None:
    """Also one that says that nothing is wrong. Then a change comes before nothing."""
    for sample in (make("delivered"), record_like(tmp_path, "like_stored")):
        report = run(STRATEGIES["search"], sample).report
        assert report.verdict == "normal"
        assert any(e.kind == "change" for e in report.timeline) or any(
            "变更记录" in t for t in report.unknowns
        )
        assert all(e.relation is None for e in report.timeline)


def test_without_metrics_no_order_is_claimed(make: Make) -> None:
    sample = make("missing_index", hidden=("prometheus",))
    changes = [e for e in run(STRATEGIES["search"], sample).report.timeline if e.kind == "change"]
    assert changes and {e.relation for e in changes} == {"unclear"}


def test_likes_have_a_timeline_too(tmp_path: Path) -> None:
    sample = record_like(tmp_path, "like_worker_down")
    result = run(STRATEGIES["search"], sample)
    assert judge(sample, result).passed
    assert {e.subject for e in result.report.timeline if e.kind == "anomaly"} >= {WORKER, LIKE_GROUP}
