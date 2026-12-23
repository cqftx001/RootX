"""Rules, search and planner on small recordings. No model is called: a script plays its part."""

import json
from typing import Any

import pytest
from scenes import (
    FANOUT,
    PAGE,
    TWO,
    WHO,
    Make,
    at,
    author_mode,
    fan_out,
    follow_seen,
    followed,
    reading,
    scene,
    series,
    statements,
)

from eval.cases import TIGHT
from eval.compare import attempt, strategies
from eval.facts import FOLLOW_GROUP, TOPIC, WORKER
from eval.oracle import LIMIT, judge
from eval.runner import run
from eval.samples import Sample
from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis.engine import STRATEGIES, Escalation, diagnose
from rootcause.diagnosis.planner import Completion, ModelFailure, plan_with
from rootcause.diagnosis.search import search
from rootcause.tools.models import METRIC_GRID

PEAK = {"rule_out": (("traffic.surge", TOPIC),)}
BLIND = {"hidden": ("prometheus",), "top_confidence": "medium"}


def solve(sample: Sample, escalate: Escalation | None = None) -> RootCauseReport:
    return run(lambda incident, box: diagnose(incident, box, escalate), sample).report


def without(scenario: str, *names: str) -> list[SnapshotReading]:
    return [r for r in scene(scenario) if not {r.tool, r.args.get("metric")} & set(names)]


def with_peak() -> list[SnapshotReading]:
    return [*without("missing_index", "produce_rate"), series("produce_rate", TOPIC, 5, 12)]


# ---- rules ----


@pytest.mark.parametrize("scenario", [*FANOUT, "pull_author"])
def test_the_rules_solve_the_simple_cases_alone(make: Make, scenario: str) -> None:
    sample = make(scenario)
    result = run(lambda incident, box: diagnose(incident, box), sample)
    assert judge(sample, result).passed and result.report.route == "rules"


def test_a_delivered_video_is_normal(make: Make) -> None:
    assert solve(make("no_fault")).verdict == "normal"


def test_a_video_that_just_came_out_is_still_expected(make: Make) -> None:
    fresh = {"exists": True, "author_id": "2", "status": "PUBLISHED", "published_at": at(57).isoformat()}
    readings = [
        *without("missing_index", "get_video_state"),
        reading("get_video_state", {"video_id": "3"}, 60, fresh),
    ]
    report = solve(make("missing_index", readings))
    assert report.verdict == "observing" and report.recheck_at == at(62)


def test_a_missing_inbox_answer_is_not_a_missing_video(make: Make) -> None:
    report = solve(make("missing_index", without("missing_index", "check_inbox_membership")))
    assert report.verdict == "unknown"


def test_a_video_older_than_the_inbox_may_have_been_trimmed(make: Make) -> None:
    trimmed = {"present": False, "size": 1000, "oldest_at": at(50).isoformat()}
    readings = [
        *without("missing_index", "check_inbox_membership"),
        reading("check_inbox_membership", {"viewer_id": "1", "video_id": "3"}, 60, trimmed),
    ]
    assert solve(make("missing_index", readings)).verdict == "unknown"


def test_two_modes_at_once_are_no_mode(make: Make) -> None:
    changing = author_mode("PULL") | {"cached_mode": "PUSH"}
    readings = [
        *without("pull_author", "get_fanout_mode"),
        reading("get_fanout_mode", {"author_id": "2"}, 60, changing),
    ]
    assert solve(make("pull_author", readings)).verdict == "unknown"


def test_a_pull_author_who_is_missing_from_the_set_of_the_viewer_is_a_fault(make: Make) -> None:
    readings = [
        *without("pull_author", "check_pull_follow"),
        reading("check_pull_follow", WHO, 60, {"present": False, "size": 1}),
    ]
    report = solve(make("pull_author", readings))
    assert [claim.type for claim in report.root_causes] == ["feed.pull_relation_gap"]


def test_the_rules_admit_what_they_cannot_decide(make: Make) -> None:
    report = solve(make("missing_index", with_peak()))
    assert (report.verdict, report.route) == ("unknown", "rules")
    assert "traffic.surge" in report.unknown_reason


def test_variants_of_a_query_are_not_compared_with_each_other(make: Make) -> None:
    """Before, one variant ran; now another that always cost more. Neither has become slower."""

    def both(seconds: float, cheap: int, dear: int) -> SnapshotReading:
        shown = statements(seconds, cheap, cheap * 500)
        page, other = shown.data["digests"]
        costly = page | {"digest_id": "c" * 64, "executions": dear, "rows_examined": dear * 400_000}
        return shown.model_copy(update={"data": {"digests": [page, costly, other]}})

    readings = [
        *without("missing_index", "mysql_top_digests"),
        both(-1, 100, 100),
        both(29, 200, 100),
        both(59, 200, 200),
    ]
    sample = make("missing_index", readings)
    assert solve(sample).verdict == "unknown"
    report = solve(sample, search)
    assert "mysql.missing_index" not in {cause.type for cause in report.root_causes}


def test_without_the_plan_of_the_query_the_rules_are_not_sure(make: Make) -> None:
    sample = make("missing_index", without("missing_index", "mysql_explain"))
    assert solve(sample).verdict == "unknown"
    assert [cause.confidence for cause in solve(sample, search).root_causes] == ["medium"]


def test_a_worker_is_only_down_if_the_last_sample_says_so(make: Make) -> None:
    ended = series("service_up", WORKER, 1, 0)
    cut = ended.model_copy(update={"data": ended.data | {"samples": ended.data["samples"][:-3]}})
    for readings in (without("worker_down", "service_up"), [*without("worker_down", "service_up"), cut]):
        sample = make("worker_down", readings)
        for escalate in (None, search):
            assert solve(sample, escalate).verdict == "unknown"


@pytest.mark.parametrize("scenario", FANOUT)
@pytest.mark.parametrize(
    ("tool", "args", "change"),
    [
        ("get_video_state", {"video_id": "3"}, {"dispatch_pending": True}),
        ("check_follow_relation", WHO, {"since": at(45).isoformat()}),
    ],
)
def test_a_video_that_never_took_this_path_blames_nobody_on_it(
    make: Make, scenario: str, tool: str, args: dict[str, str], change: dict[str, Any]
) -> None:
    [usual] = [r for r in scene(scenario) if r.tool == tool]
    readings = [*without(scenario, tool), reading(tool, args, 60, usual.data | change)]
    sample = make(scenario, readings)
    for escalate in (None, search):
        assert solve(sample, escalate).verdict == "unknown"


def test_a_short_inbox_has_lost_nothing(make: Make) -> None:
    """Only a full inbox drops old entries. Here a newer video simply arrived first."""
    short = {"present": False, "size": 1, "oldest_at": at(50).isoformat()}
    readings = [
        *without("worker_down", "check_inbox_membership"),
        reading("check_inbox_membership", {"viewer_id": "1", "video_id": "3"}, 60, short),
    ]
    assert solve(make("worker_down", readings)).verdict == "fault"


@pytest.mark.parametrize("scenario", FANOUT)
def test_a_fault_of_today_does_not_explain_a_video_lost_before_it(make: Make, scenario: str) -> None:
    [usual] = [r for r in scene(scenario) if r.tool == "get_video_state"]
    old = usual.data | {"published_at": at(10).isoformat()}
    readings = [*without(scenario, "get_video_state"), reading("get_video_state", {"video_id": "3"}, 60, old)]
    for escalate in (None, search):
        assert solve(make(scenario, readings), escalate).verdict == "unknown"


@pytest.mark.parametrize(("lost", "verdict"), [(1, "fault"), (3, "unknown")])
def test_an_average_needs_most_of_its_samples(make: Make, lost: int, verdict: str) -> None:
    usual = series("produce_rate", TOPIC, 5, 50)
    kept = [s for i, s in enumerate(usual.data["samples"]) if not 7 <= i < 7 + lost]
    gappy = usual.model_copy(update={"data": usual.data | {"samples": kept}})
    report = solve(make("publish_surge", [*without("publish_surge", "produce_rate"), gappy]), search)
    assert report.verdict == verdict
    if verdict == "unknown":
        assert [r.kind for r in report.escalation_reasons] == ["missing_data"]


def test_a_question_without_an_answer_is_missing_data(make: Make) -> None:
    usual = series("produce_rate", TOPIC, 5, 5)
    late = [s for s in usual.data["samples"] if s["at"] >= at(30).isoformat()]
    readings = [
        *without("missing_index", "produce_rate"),
        usual.model_copy(update={"data": usual.data | {"samples": late}}),
    ]
    [reason] = solve(make("missing_index", readings), search).escalation_reasons
    assert (reason.kind, reason.missing_sources) == ("missing_data", ["prometheus"])
    assert reason.evidence_ids


def test_a_series_without_its_end_is_missing_data_too(make: Make) -> None:
    ended = series("service_up", WORKER, 1, 0)
    cut = ended.model_copy(update={"data": ended.data | {"samples": ended.data["samples"][:-1]}})
    sample = make("worker_down", [*without("worker_down", "service_up"), cut])
    [reason] = solve(sample, search).escalation_reasons
    assert (reason.kind, reason.missing_sources) == ("missing_data", ["prometheus"])


def test_the_rules_show_which_query_left_them_without_an_answer(make: Make) -> None:
    sample = make("missing_index", without("missing_index", "check_inbox_membership"))
    result = run(lambda incident, box: diagnose(incident, box), sample)
    shown = {e.evidence_id: e for e in result.evidence}
    assert [shown[i].complete for i in result.report.finding_evidence_ids] == [False]


def test_metrics_are_read_up_to_the_end_of_the_window(make: Make) -> None:
    result = run(lambda incident, box: diagnose(incident, box, search), make("worker_down"))
    steps = {call.args["step_seconds"] for call in result.calls if call.tool == "prom_query_range"}
    assert steps == {METRIC_GRID}


# ---- search ----


def test_the_search_goes_on_where_the_rules_were_refuted(make: Make) -> None:
    sample = make("missing_index", with_peak(), **PEAK)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert judge(sample, result).passed
    assert [r.kind for r in result.report.escalation_reasons] == ["rule_refuted"]


def test_the_search_works_without_the_metrics_and_is_less_sure(make: Make) -> None:
    sample = make("missing_index", **BLIND)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert judge(sample, result).passed
    [claim] = result.report.root_causes
    assert claim.confidence == "medium"
    assert [r.kind for r in result.report.escalation_reasons] == ["missing_data"]
    # A source that failed once is left alone.
    assert sum(call.tool == "prom_query_range" for call in result.calls) == 1


def test_nothing_is_confirmed_when_the_deciding_source_is_gone(make: Make) -> None:
    sample = make("missing_index", hidden=("prometheus", "mysql"))
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    report = result.report
    assert report.verdict == "unknown" and not report.root_causes
    gaps = {e.evidence_id for e in result.evidence if not e.complete}
    assert gaps and gaps <= set(report.finding_evidence_ids)


def test_a_missing_index_that_slows_nothing_is_not_the_cause(make: Make) -> None:
    """As with the PULL authors: the index is gone, but the page costs what it always did."""
    readings = [
        *without("missing_index", "mysql_top_digests"),
        statements(-1, 100, 50_000),
        statements(29, 200, 100_000),
        statements(59, 300, 150_000),
    ]
    report = solve(make("missing_index", readings), search)
    assert report.verdict == "unknown"
    assert "mysql.missing_index" in {entry.type for entry in report.ruled_out}


def test_a_worker_that_still_reports_is_not_down(make: Make) -> None:
    """No members, but the process is up: something else is wrong with it."""
    readings = [*without("worker_down", "service_up"), series("service_up", WORKER, 1, 1)]
    assert solve(make("worker_down", readings), search).verdict == "unknown"


def test_half_a_surge_explains_nothing(make: Make) -> None:
    readings = [*without("publish_surge", "produce_rate"), series("produce_rate", TOPIC, 5, 7)]
    assert solve(make("publish_surge", readings), search).verdict == "unknown"


def test_the_busiest_variant_of_the_query_decides(make: Make) -> None:
    """The same choice as in the diagnosis, otherwise the two disagree about the same evidence."""

    def two(seconds: float, runs: int, dear: int) -> SnapshotReading:
        shown = statements(seconds, runs, runs * 500)
        page, other = shown.data["digests"]
        slower = page | {"digest_id": "c" * 64, "rows_examined": dear}
        return shown.model_copy(update={"data": {"digests": [page, slower, other]}})

    kept = [r for r in scene("missing_index") if r.tool not in ("mysql_top_digests", "mysql_explain")]
    sample = make("missing_index", [*kept, two(-1, 100, 1_000), two(29, 200, 2_000), two(59, 300, 52_000)])
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert judge(sample, result).passed


def test_a_second_fault_next_to_a_confirmed_one_leaves_the_rules(make: Make) -> None:
    sample = make(TWO)
    alone = solve(sample)
    assert (alone.verdict, alone.route) == ("unknown", "rules")
    assert alone.candidates == ["kafka.consumer_down", "mysql.missing_index"]
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert judge(sample, result).passed and judge(sample, result).found == 2
    assert [r.kind for r in result.report.escalation_reasons] == ["multi_anomaly"]


def test_with_few_queries_the_rules_do_not_even_start(make: Make) -> None:
    sample = make(TWO, budget=TIGHT, partial=True)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    [reason] = result.report.escalation_reasons
    assert reason.kind == "budget_insufficient" and reason.budget_left.calls == 4
    assert judge(sample, result).passed
    # What there was no query left for is said, not dropped.
    assert result.report.candidates == ["mysql.missing_index"]


def test_without_the_database_the_true_cause_stays_a_candidate(make: Make) -> None:
    sample = make("missing_index", with_peak(), hidden=("mysql",), undecidable=True, **PEAK)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert judge(sample, result).passed and result.report.verdict == "unknown"


@pytest.mark.parametrize("budget", [None, Budget(calls=7, heavy_calls=0, tokens=0, wall_ms=9000)])
def test_a_lost_pull_relation_needs_no_look_at_the_fan_out(make: Make, budget: Budget | None) -> None:
    sample = make("pull_relation_gap", **({"budget": budget} if budget else {}))
    result = run(lambda incident, box: diagnose(incident, box), sample)
    assert judge(sample, result).passed and result.report.route == "rules"
    assert "prom_query_range" not in {call.tool for call in result.calls}
    [asked] = [call.args for call in result.calls if call.tool == "kafka_group_describe"]
    assert asked["group"] == FOLLOW_GROUP


@pytest.mark.parametrize("strategy", STRATEGIES.values())
def test_a_follow_that_may_still_be_retried_is_no_lost_relation(make: Make, strategy: Any) -> None:
    readings = [*without("pull_relation_gap", "check_follow_relation"), followed(since=45)]
    assert run(strategy, make("pull_relation_gap", readings)).report.verdict == "unknown"


@pytest.mark.parametrize("strategy", STRATEGIES.values())
@pytest.mark.parametrize(
    "stuck",
    [
        followed(unsent=1),  # never got to Kafka
        followed(unsent=None),
        follow_seen(lag=90),  # the worker has not got to it
        follow_seen(lag=89),  # it may have, or not
    ],
)
def test_a_follow_the_worker_never_saw_is_no_lost_relation(
    make: Make, stuck: SnapshotReading, strategy: Any
) -> None:
    readings = [
        stuck if (r.tool, r.args) == (stuck.tool, stuck.args) else r for r in scene("pull_relation_gap")
    ]
    assert stuck in readings
    assert run(strategy, make("pull_relation_gap", readings)).report.verdict == "unknown"


@pytest.mark.parametrize("strategy", STRATEGIES.values())
def test_a_worker_with_nothing_left_to_do_did_not_keep_the_video(make: Make, strategy: Any) -> None:
    readings = [*without("worker_down", "kafka_group_describe"), *fan_out(0, 0)]
    assert run(strategy, make("worker_down", readings)).report.verdict == "unknown"


@pytest.mark.parametrize("strategy", STRATEGIES.values())
@pytest.mark.parametrize("scenario", FANOUT)
def test_a_long_queue_did_not_keep_a_video_that_has_left_it(make: Make, scenario: str, strategy: Any) -> None:
    """Dead-lettered, say, and only then the fault began. The other videos are late because of it."""
    down = scenario == "worker_down"
    passed = [*without(scenario, "kafka_group_describe"), *fan_out(0 if down else 1, 60, 10, 20)]
    report = run(strategy, make(scenario, passed)).report
    assert report.verdict == "unknown" and not report.root_causes and not report.candidates
    if strategy is not STRATEGIES["fixed"]:
        assert "死信队列" in f"{report.unknown_reason}"
    # Between the two marks nobody can tell.
    unclear = [*without(scenario, "kafka_group_describe"), *fan_out(0 if down else 1, 60, 30, 50)]
    report = run(strategy, make(scenario, unclear)).report
    assert all(claim.confidence == "medium" for claim in report.root_causes)
    assert not (down and report.root_causes)


@pytest.mark.parametrize("strategy", STRATEGIES.values())
def test_a_worker_that_may_be_restarting_is_not_called_stopped(make: Make, strategy: Any) -> None:
    """Gone from the group, and down at the last sample, but up ten seconds before."""
    down = series("service_up", WORKER, 1, 0)
    samples = [s | {"value": 0 if s["at"] >= at(55).isoformat() else 1} for s in down.data["samples"]]
    brief = down.model_copy(update={"data": down.data | {"samples": samples}})
    report = run(strategy, make("worker_down", [*without("worker_down", "service_up"), brief])).report
    assert (report.verdict, report.root_causes) == ("unknown", [])


def test_the_backlog_is_not_measured_before_the_arrivals(make: Make) -> None:
    sample = make(TWO, budget=TIGHT, partial=True)
    result = run(lambda incident, box: diagnose(incident, box, search), sample)
    assert "group_lag" not in {call.args.get("metric") for call in result.calls}


# ---- planner ----


class Script:
    def __init__(self, *answers: Any, tokens: int = 100) -> None:
        self.answers = list(answers)
        self.questions: list[str] = []
        self._tokens = tokens

    def complete(self, system: str, user: str, timeout: float, max_tokens: int) -> Completion:
        self.questions.append(user)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return Completion(answer if isinstance(answer, str) else json.dumps(answer), self._tokens)


def step(*checks: str, cause: str | None = None, done: bool = False) -> dict[str, Any]:
    return {"reason": "because", "checks": list(checks), "causes": [cause] if cause else [], "done": done}


DATABASE = step("statements", "indexes")
FOUND = step(cause="mysql.missing_index", done=True)


def test_the_model_chooses_and_the_code_confirms(make: Make) -> None:
    sample = make("missing_index", with_peak(), **PEAK)
    model = Script(DATABASE, FOUND)
    result = run(lambda incident, box: diagnose(incident, box, plan_with(model)), sample)
    assert judge(sample, result).passed
    assert result.report.cost.tokens == 200
    assert "because" not in result.report.model_dump_json()  # nobody has checked what a model writes


@pytest.mark.parametrize("cause", ["mysql.missing_index", "kafka.consumer_down", "traffic.surge"])
def test_a_claim_without_evidence_is_dropped(make: Make, cause: str) -> None:
    sample = make("missing_index", with_peak())
    report = solve(sample, plan_with(Script(step(cause=cause, done=True))))
    assert report.verdict == "unknown" and not report.root_causes


@pytest.mark.parametrize("last", [False, True])
def test_the_order_of_the_checks_does_not_matter(make: Make, last: bool) -> None:
    names = ["statements", "indexes", "follower_plan"] if last else ["follower_plan", "statements", "indexes"]
    sample = make("missing_index", with_peak(), **PEAK)
    model = Script(step(*names), FOUND)
    [claim] = solve(sample, plan_with(model)).root_causes
    assert claim.confidence == "high"
    assert f"（语句 {PAGE[:12]}）" in model.questions[1] and f"语句 {PAGE[:12]} SELECT" in model.questions[1]


def test_a_cause_the_model_does_not_name_is_not_added(make: Make) -> None:
    report = solve(make("missing_index", with_peak()), plan_with(Script(DATABASE, step(done=True))))
    assert report.verdict == "unknown"
    assert "mysql.missing_index" in report.candidates  # but it does not vanish either
    [note] = [n for n in report.unknowns if n.startswith("mysql.missing_index")]
    assert "已通过核验" in note and all(i in note for i in report.finding_evidence_ids)


@pytest.mark.parametrize(
    "nonsense",
    ["no json", step("drop_table"), step("arrivals", cause="made.up"), step("follower_plan"), {"checks": []}],
)
def test_an_invalid_answer_is_explained_and_may_be_corrected(make: Make, nonsense: Any) -> None:
    sample = make("missing_index", with_peak(), **PEAK)
    model = Script(nonsense, DATABASE, FOUND)
    result = run(lambda incident, box: diagnose(incident, box, plan_with(model)), sample)
    assert "上一次输出无效" in model.questions[1] and "上一次输出无效" not in model.questions[2]
    assert judge(sample, result).passed


def test_a_model_that_never_makes_sense_or_never_answers_ends_as_unknown(make: Make) -> None:
    sample = make("missing_index", with_peak())
    for answers in (["?"] * 3, [ModelFailure("timeout")]):
        model = Script(*answers)
        assert solve(sample, plan_with(model)).verdict == "unknown" and not model.answers


@pytest.mark.parametrize(("tokens", "questions"), [(LIMIT.tokens, 1), (LIMIT.tokens // 2 + 1, 2)])
def test_an_answer_beyond_the_token_limit_does_not_count(make: Make, tokens: int, questions: int) -> None:
    model = Script(DATABASE, FOUND, tokens=tokens)
    assert solve(make("missing_index", with_peak()), plan_with(model)).verdict == "unknown"
    assert len(model.questions) == questions


def test_checks_beyond_the_token_limit_are_not_run(make: Make) -> None:
    model = Script(DATABASE, tokens=LIMIT.tokens + 1)
    result = run(
        lambda incident, box: diagnose(incident, box, plan_with(model)), make("missing_index", with_peak())
    )
    assert not any(call.tool == "mysql_table_indexes" for call in result.calls)


def test_the_model_sees_what_the_search_decides_by(make: Make) -> None:
    """Two incidents that only differ in the cost of the page have to look different."""
    cheap = [r for r in with_peak() if r.tool != "mysql_top_digests"]
    cheap += [statements(-1, 100, 50_000), statements(29, 200, 100_000), statements(59, 300, 150_000)]
    seen = []
    for readings in (with_peak(), cheap):
        model = Script(DATABASE, step(done=True))
        solve(make("missing_index", readings), plan_with(model))
        seen.append(model.questions[1])
    assert seen[0] != seen[1]


def test_the_model_is_not_told_the_answer(make: Make) -> None:
    model = Script(DATABASE, FOUND)
    solve(make("missing_index", with_peak(), **PEAK), plan_with(model))
    for question in model.questions:
        assert not any(word in question for word in ("T-1", "S1", "missing_index scenario", "rule_out"))


# ---- comparison ----


def test_the_model_is_counted_from_outside_and_a_crash_is_a_failed_sample(make: Make) -> None:
    sample = make("missing_index", with_peak(), **PEAK)

    def play(*answers: Any) -> Any:
        model = Script(*answers)
        return attempt("D", strategies(model)["D"], sample, 1, model)

    good = play(DATABASE, FOUND)
    assert (good.passed, good.model_calls, good.tokens, good.route) == (True, 2, 200, "model")
    crashed = play(RuntimeError("boom"))
    assert not crashed.passed and crashed.judgement is None and "boom" in crashed.error


def test_the_simple_cases_never_reach_the_model(make: Make) -> None:
    model = Script()
    result = attempt("D", strategies(model)["D"], make("worker_down"), 1, model)
    assert result.passed and result.model_calls == 0
