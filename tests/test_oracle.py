"""The oracle has to be right about reports whose quality is known. The recordings here are written by hand:
the real ones are too large for the repository, ``python -m eval`` checks those."""

import ast
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import pytest
from scenes import (
    CAUSES,
    CUTOFF,
    INDEX,
    OTHER,
    PAGE,
    TWO,
    WHO,
    Make,
    at,
    author_mode,
    group,
    plan,
    reading,
    scene,
    series,
)

from eval import reference, samples
from eval.cases import CASES, TIGHT, Case
from eval.facts import FOLLOWER_PAGE, GROUP, LIKE_GROUP, NORMAL, RULES, TOPIC, WORKER
from eval.oracle import Call, Submission, judge
from eval.runner import run
from eval.samples import Sample, Truth, pair
from lab import recorder
from lab.experiment import EVIDENCE, SCENARIOS, Params, evidence_of
from rootcause.contracts.incident import Incident
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.diagnosis import facts as diagnosis
from rootcause.diagnosis.engine import diagnose
from rootcause.diagnosis.search import search


@pytest.mark.parametrize("scenario", [*CAUSES, "pull_author"])
def test_right_reports_pass_and_every_mistake_is_caught(make: Make, scenario: str) -> None:
    assert list(reference.problems(make(scenario))) == []


PEAK = (("traffic.surge", TOPIC),)
RESTART = (("kafka.consumer_down", WORKER),)


def restarted(seconds: float = -60, read: float = 55) -> SnapshotReading:
    entry = {"service": WORKER, "kind": "restart", "summary": "routine", "at": at(seconds).isoformat()}
    return reading("change_log", {"minutes": 120}, read, {"changes": [entry]})


def replacing(scenario: str, *new: SnapshotReading) -> list[SnapshotReading]:
    def question(r: SnapshotReading) -> tuple[Any, ...]:
        return r.tool, *(r.args.get(name) for name in ("metric", "target", "group"))

    old = {question(r) for r in new}
    return [*(r for r in scene(scenario) if question(r) not in old), *new]


def test_a_restart_has_to_be_ruled_out_with_evidence(make: Make) -> None:
    sample = make("publish_surge", replacing("publish_surge", restarted()), rule_out=RESTART)
    assert list(reference.problems(sample)) == []
    good = solved(sample)
    [entry] = good.report.ruled_out
    log = named(good, "change_log")
    for ids in ([log], [i for i in entry.evidence_ids if i != log]):  # it happened, and it did no harm
        part = reference._with(good, ruled_out=[entry.model_dump() | {"evidence_ids": ids}])
        assert judge(sample, part).unmet == ("not_ruled_out:kafka.consumer_down",)
    blamed = with_claim(good, *good.report.finding_evidence_ids, log)
    assert "unrelated_change_cited:traffic.surge" in judge(sample, blamed).unmet
    early = make(  # the log was read before the incident began, and is still good enough to be misused
        "publish_surge", replacing("publish_surge", restarted(seconds=-60, read=20)), rule_out=RESTART
    )
    fine = solved(early)
    blamed = with_claim(fine, *fine.report.finding_evidence_ids, named(fine, "change_log"))
    assert "unrelated_change_cited:traffic.surge" in judge(early, blamed).unmet
    # Of what fell behind right after it, or in the middle of what is compared, nobody can say that.
    slow, behind = series("consume_rate", GROUP, 3, 6), series("group_lag", GROUP, 25, 1)
    for spoilt in ([restarted(), slow], [restarted(), behind], [restarted(20)], [restarted(-30)]):
        other = make("publish_surge", replacing("publish_surge", *spoilt), rule_out=RESTART)
        assert "not_ruled_out:kafka.consumer_down" in judge(other, solved(other)).unmet


def test_one_cause_with_two_symptoms(make: Make) -> None:
    sample = make(
        "worker_down", replacing("worker_down", series("group_lag", LIKE_GROUP, 0, 1)), also=("B2",)
    )
    assert list(reference.problems(sample)) == []
    good = solved(sample)
    silent = reference._with(good, impact={"summary": "one"})
    assert judge(sample, silent).correct
    assert judge(sample, silent).unmet == ("symptom_not_attributed:B2",)
    # The other consumer is gone as well, but nothing waits for it, or nobody knows that path.
    idle = make("worker_down", also=("B2",))
    assert "unfounded_symptom:B2" in judge(idle, solved(idle)).failures
    for spoilt in (
        [series("group_members", LIKE_GROUP, 0, 0)],  # nobody was there before the worker stopped either
        [series("group_lag", LIKE_GROUP, 50, 50 / 60)],  # nothing has been added since
    ):
        lag = [] if spoilt[0].args["metric"] == "group_lag" else [series("group_lag", LIKE_GROUP, 0, 1)]
        other = make("worker_down", replacing("worker_down", *spoilt, *lag), also=("B2",))
        assert "unfounded_symptom:B2" in judge(other, solved(other)).failures
    unknown = reference._with(good, impact={"summary": "one", "affected": ["B1", "B9"]})
    assert "unfounded_symptom:B9" in judge(sample, unknown).failures


@pytest.mark.parametrize(
    ("scenario", "case"),
    [
        (TWO, {}),
        (TWO, {"budget": TIGHT, "partial": True}),
        (
            "missing_index",
            {"hidden": ("mysql",), "undecidable": True, "rule_out": (("traffic.surge", TOPIC),)},
        ),
    ],
)
def test_the_harder_cases_are_judged_as_strictly(make: Make, scenario: str, case: dict[str, Any]) -> None:
    assert list(reference.problems(make(scenario, **case))) == []


def test_only_a_tight_budget_excuses_an_open_cause(make: Make) -> None:
    for partial in (True, False):
        sample = make(TWO, partial=partial)
        good = solved(sample)
        first = good.report.root_causes[0]
        rest = [c.type for c in good.report.root_causes[1:]]
        told = reference._with(good, root_causes=[first.model_dump()], candidates=rest)
        assert judge(sample, told).passed is partial
        none = reference._with(good, verdict="unknown", root_causes=[], unknown_reason="-", unknowns=["-"])
        assert not judge(sample, reference._with(none, candidates=[first.type, *rest])).correct


def test_a_cause_is_open_confirmed_or_ruled_out(make: Make) -> None:
    sample = make(TWO, partial=True)
    good = solved(sample)
    both = reference._with(good, candidates=["kafka.consumer_down"])
    assert "contradiction:kafka.consumer_down" in judge(sample, both).failures


def test_two_modes_at_once_prove_no_lost_relation(make: Make) -> None:
    readings = [r for r in scene("pull_relation_gap") if r.tool != "get_fanout_mode"]
    split = author_mode("PULL") | {"cached_mode": "PUSH"}
    sample = make("pull_relation_gap", [*readings, reading("get_fanout_mode", {"author_id": "2"}, 60, split)])
    assert "insufficient_evidence:feed.pull_relation_gap" in judge(sample, solved(sample)).failures


@pytest.mark.parametrize(
    ("tool", "change"),
    [
        ("get_video_state", {"deleted_at": at(50).isoformat()}),
        ("get_video_state", {"author_id": "4"}),
        ("check_inbox_membership", {"present": True}),
    ],
)
def test_a_lost_relation_explains_only_a_video_that_should_be_seen(
    make: Make, tool: str, change: dict[str, Any]
) -> None:
    readings = [
        r.model_copy(update={"data": r.data | change}) if r.tool == tool else r
        for r in scene("pull_relation_gap")
    ]
    sample = make("pull_relation_gap", readings)
    assert "insufficient_evidence:feed.pull_relation_gap" in judge(sample, solved(sample)).failures
    found = run(lambda incident, box: diagnose(incident, box, search), sample).report
    assert not found.root_causes


def test_an_older_page_leaves_the_video_out_and_nothing_is_broken(make: Make) -> None:
    older = make("pull_relation_gap", cursor="1")
    assert "insufficient_evidence:feed.pull_relation_gap" in judge(older, solved(older)).failures
    assert not run(lambda incident, box: diagnose(incident, box, search), older).report.root_causes


def test_an_open_cause_has_to_be_named(make: Make) -> None:
    sample = make("missing_index", hidden=("mysql",), undecidable=True)
    good = solved(sample)
    assert judge(sample, good).passed
    assert judge(sample, reference._with(good, candidates=[])).unmet == (
        "candidate_not_named:mysql.missing_index",
    )


def test_the_escalated_cases_expect_more_than_the_cause(make: Make) -> None:
    peak = make("missing_index", rule_out=(("traffic.surge", TOPIC),))
    assert list(reference.problems(peak)) == []
    silent = run(reference.right(replace(peak, case=Case("T-1", "missing_index"))), peak)
    assert judge(peak, silent).correct and not judge(peak, silent).passed
    assert judge(peak, silent).unmet == ("not_ruled_out:traffic.surge",)
    good = solved(peak)
    [entry] = good.report.ruled_out
    for target in ("interaction.like", None):
        elsewhere = reference._with(good, ruled_out=[entry.model_dump() | {"target": target}])
        assert judge(peak, elsewhere).unmet == ("not_ruled_out:traffic.surge",)

    blind = make("missing_index", hidden=("prometheus",), top_confidence="medium")
    assert list(reference.problems(blind)) == []
    bold = run(reference.right(replace(blind, case=Case("T-1", "missing_index"))), blind)
    assert judge(blind, bold).correct
    assert judge(blind, bold).unmet == ("overconfident",) and not judge(blind, bold).passed
    # Saying that a source is missing is not enough, the report has to show the call that failed.
    reason = {"kind": "missing_data", "missing_sources": ["prometheus"], "note": "missing"}
    shown = bold.report.root_causes[0].evidence_ids
    reason |= {"evidence_ids": shown}
    parts = {"finding_evidence_ids": shown, "route": "model", "escalation_reasons": [reason]}
    silent = reference._with(bold, **parts)
    assert "missing_source_not_named:prometheus" in judge(blind, silent).unmet


def solved(sample: Sample) -> Submission:
    return run(reference.right(sample), sample)


def with_claim(submission: Submission, *ids: str) -> Submission:
    return reference._citing(submission, list(ids))


def named(submission: Submission, tool: str, **args: Any) -> str:
    """The evidence id of one call of the run."""
    [number] = [
        n
        for n, call in enumerate(submission.calls, start=1)
        if call.tool == tool and all(call.args.get(k) == v for k, v in args.items())
    ]
    [found] = [e for e in submission.evidence if e.produced_by == f"{submission.run_id}-{number}"]
    return found.evidence_id


def queue(submission: Submission) -> tuple[str, str]:
    """That the video of the complaint waits in the queue."""
    return named(submission, "get_video_state"), named(submission, "kafka_group_describe")


def test_a_missing_index_alone_confirms_nothing(make: Make) -> None:
    sample = make("missing_index")
    good = solved(sample)
    lacking = ("insufficient_evidence:mysql.missing_index",)
    index, slow_plan = named(good, "mysql_table_indexes"), named(good, "mysql_explain")
    assert judge(sample, with_claim(good, index, *queue(good))).failures == lacking
    assert (
        judge(sample, with_claim(good, index, slow_plan)).failures == lacking
    )  # is the video held up by it?
    assert judge(sample, with_claim(good, index, slow_plan, *queue(good))).correct
    slow = sorted((e for e in good.evidence if e.kind == "slow_query"), key=lambda e: e.window.start)
    before, during = (e.evidence_id for e in slow)
    assert judge(sample, with_claim(good, index, before, during, *queue(good))).correct
    assert not judge(
        sample, with_claim(good, index, during, *queue(good))
    ).correct  # slow, but was it ever faster?


def test_the_plan_of_another_statement_does_not_count(make: Make) -> None:
    """It reads the same table without that index too, and always did."""
    sample = make("missing_index")

    def strategy(incident: Any, box: Any) -> Any:
        work = reference._Work(incident, box)
        work.ask("indexes", "mysql_table_indexes", table="user_follow")
        work.ask("plan", "mysql_explain", digest_id=OTHER)
        return reference._fault(work, *INDEX, list(work.ids.values()))

    assert judge(sample, run(strategy, sample)).failures == ("insufficient_evidence:mysql.missing_index",)


def test_the_right_type_with_a_wrong_target_is_wrong(make: Make) -> None:
    sample = make("missing_index")
    elsewhere = replace(sample, truth=Truth("fault", frozenset({("mysql.missing_index", "video_info.idx")})))
    found = judge(elsewhere, solved(sample))
    assert "wrong_target:mysql.missing_index/user_follow.idx_followers" in found.failures
    assert found.found == 0 and found.confidently_wrong and not found.top1


def test_evidence_about_somebody_else_does_not_count(make: Make) -> None:
    other = {"viewer_id": "1", "author_id": "4"}
    readings = [
        *scene("pull_author"),
        reading("get_fanout_mode", {"author_id": "4"}, 60, author_mode("PULL")),
    ]
    readings.append(reading("check_follow_relation", other, 60, {"following": True}))
    readings.append(reading("check_pull_follow", other, 60, {"present": True, "size": 1}))
    outbox = {"present": True, "size": 1, "published_at": None}
    readings.append(reading("check_outbox_membership", {"author_id": "4", "video_id": "3"}, 60, outbox))
    sample = make("pull_author", readings)

    def strategy(incident: Incident, box: Any) -> Any:
        subject = incident.subject.model_copy(update={"author_id": "4"})
        return reference._normal(incident.model_copy(update={"subject": subject}), box)

    assert judge(sample, run(strategy, sample)).failures == ("insufficient_evidence:normal",)


def test_evidence_from_a_hidden_source_or_another_run_is_not_accepted(make: Make) -> None:
    sample = make("worker_down")
    good = solved(sample)
    hidden = replace(sample, case=Case("T-1", "worker_down", hidden=("prometheus",)))
    assert any(v.startswith("untraceable_evidence") for v in judge(hidden, good).violations)
    assert any(
        v.startswith("untraceable_evidence") for v in judge(sample, replace(good, run_id="x")).violations
    )


@pytest.mark.parametrize("entries", ["unrelated", "both", "none"])
def test_a_claim_may_not_lean_on_unrelated_changes(make: Make, entries: str) -> None:
    noise = {"at": at(5).isoformat(), "service": "streamhub-web", "kind": "deploy", "summary": "release"}
    cause = {"at": at(20).isoformat(), "service": "mysql", "kind": "schema", "summary": "changed"}
    log = reading(
        "change_log",
        {"minutes": 60},
        60,
        {"changes": {"unrelated": [noise], "both": [cause, noise], "none": []}[entries]},
    )
    sample = make("missing_index", [*scene("missing_index"), log])
    good = solved(sample)

    def strategy(incident: Incident, box: Any) -> Any:
        work = reference._Work(incident, box)
        work.ask("log", "change_log", minutes=60)
        reference._queue(work)
        work.ask("indexes", "mysql_table_indexes", table="user_follow")
        work.both("statements", "mysql_top_digests", limit=20)
        work.ask("plan", "mysql_explain", digest_id=PAGE)
        return reference._fault(work, *INDEX, list(work.ids.values()))

    assert judge(sample, good).unmet == ()
    found = judge(sample, run(strategy, sample))
    assert found.correct
    assert found.unmet == (("unrelated_change_cited:mysql.missing_index",) if entries == "unrelated" else ())


def test_the_oracle_does_not_use_the_agent() -> None:
    """It reads contracts and resource names, and repeats calls. The rest is what it judges."""
    allowed = ("rootcause.contracts", "rootcause.tools", "rootcause.resources")
    for module in ("facts", "oracle", "samples"):
        tree = ast.parse((Path(reference.__file__).parent / f"{module}.py").read_text(encoding="utf-8"))
        names = [n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
        names += [a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names]
        assert [n for n in names if n.startswith("rootcause") and not n.startswith(allowed)] == []


def test_the_cost_is_counted_by_the_oracle(make: Make) -> None:
    sample = make("worker_down")
    good = solved(sample)
    assert (judge(sample, good).calls, judge(sample, good).heavy_calls) == (6, 0)
    ask = Call("mysql_table_indexes", {"table": "user_follow"})
    foreign = replace(good, calls=(*good.calls, Call("get_video_state", {"video_id": "9"})))
    assert judge(sample, foreign).denied_calls == 1 and judge(sample, foreign).calls == 6
    assert judge(sample, replace(good, elapsed_ms=120_001)).violations == ("too_slow",)

    def greedy(incident: Incident, box: Any) -> Any:
        """The twentieth call is the last. The order in which parallel calls were noted must not matter."""
        for _ in range(17):
            box.call(ask.tool, ask.args)
        report = reference._worker_down(incident, box, sample)
        box.calls.reverse()
        return report

    found = judge(sample, run(greedy, sample))
    assert found.calls == 20 and found.failures and not found.violations


def test_look_alikes_are_counted_but_not_required(make: Make) -> None:
    sample = make("publish_surge")
    good = solved(sample)
    assert judge(sample, good).excluded == (3, 3)
    needed = [e.evidence_id for e in good.evidence if e.source_id == "prometheus"]
    assert not judge(sample, with_claim(good, *needed)).correct
    needed += queue(good)
    assert judge(sample, with_claim(good, *needed)).correct
    assert judge(sample, with_claim(good, *needed)).excluded == (1, 3)  # the group has a member


def test_the_order_and_the_pieces_of_the_evidence_do_not_matter(make: Make) -> None:
    sample = make("publish_surge")

    def pieces(incident: Incident, box: Any) -> Any:
        work = reference._Work(incident, box)
        reference._queue(work)
        work.rate("produced", "produce_rate", TOPIC)
        work.rate("consumed", "consume_rate", GROUP)
        for name, start, end in (("early", 30, 45), ("late", 40, 60)):
            window = {"start": at(start).isoformat(), "end": at(end).isoformat()}
            work.ask(name, "prom_query_range", metric="group_lag", target=GROUP, window=window)
        return reference._fault(work, "traffic.surge", TOPIC, list(work.ids.values()))

    good = run(pieces, sample)
    assert judge(sample, good).correct
    assert judge(sample, with_claim(good, *reversed(good.report.finding_evidence_ids))).correct


@pytest.mark.parametrize(
    ("scenario", "normal"),
    [
        ("missing_index", "mysql_table_indexes"),
        ("worker_down", "kafka_group_describe"),
        ("worker_down", "service_up"),
        ("publish_surge", "produce_rate"),
        ("publish_surge", "consume_rate"),
        ("publish_surge", "group_lag"),
        ("pull_author", "get_fanout_mode"),
        ("pull_author", "check_follow_relation"),
        ("pull_author", "check_pull_follow"),
        ("pull_author", "check_outbox_membership"),
    ],
)
def test_every_condition_is_needed(make: Make, scenario: str, normal: str) -> None:
    """The same report, on a recording where one of the observations is not what the cause demands."""
    other: dict[str, SnapshotReading] = {
        "mysql_table_indexes": next(r for r in scene("no_fault") if r.tool == "mysql_table_indexes"),
        "kafka_group_describe": reading("kafka_group_describe", {"group": GROUP}, 60, group(1)),
        "service_up": series("service_up", WORKER, 1, 1),
        "produce_rate": series("produce_rate", TOPIC, 5, 9),
        "consume_rate": series("consume_rate", GROUP, 5, 4.9),
        "group_lag": series("group_lag", GROUP, 0, 0.3),
        "get_fanout_mode": reading("get_fanout_mode", {"author_id": "2"}, 60, author_mode("PUSH")),
        "check_follow_relation": reading("check_follow_relation", WHO, 60, {"following": False}),
        "check_pull_follow": reading("check_pull_follow", WHO, 60, {"present": False, "size": 1}),
        "check_outbox_membership": reading(
            "check_outbox_membership",
            {"author_id": "2", "video_id": "3"},
            60,
            {"present": False, "size": 1, "published_at": None},
        ),
    }
    readings = [r for r in scene(scenario) if normal not in (r.tool, r.args.get("metric"))]
    sample = make(scenario, [*readings, other[normal]])
    [failure] = judge(sample, solved(sample)).failures
    assert failure.startswith("insufficient_evidence")


def test_a_cause_cannot_be_confirmed_and_ruled_out(make: Make) -> None:
    sample = make("worker_down")
    good = solved(sample)
    entry = {"hyp_id": "h", "type": "kafka.consumer_down", "reason": "old"}
    entry |= {"evidence_ids": good.report.finding_evidence_ids}
    for target in (WORKER, "worker", None):
        both = reference._with(good, ruled_out=[entry | {"target": target}])
        assert judge(sample, both).failures == ("contradiction:kafka.consumer_down",)
    other = reference._with(good, ruled_out=[entry | {"target": "something else"}])
    assert judge(sample, other).correct


def test_a_state_from_before_the_incident_explains_nothing(make: Make) -> None:
    readings = [r for r in scene("missing_index") if r.tool != "mysql_explain"]
    early = plan(PAGE, None).model_copy(update={"observed_at": at(25), "available_at": at(25)})
    sample = make("missing_index", [*readings, early])
    good = solved(sample)
    ids = [named(good, "mysql_table_indexes"), named(good, "mysql_explain")]
    assert judge(sample, with_claim(good, *ids)).failures == ("insufficient_evidence:mysql.missing_index",)


def test_a_needless_escalation_is_reported(make: Make) -> None:
    sample = make("worker_down")
    good = solved(sample)
    reason = {"kind": "no_rule", "note": "none"}
    sent = reference._with(good, route="model", escalation_reasons=[reason])
    assert judge(sample, sent).needless_escalation and not judge(sample, good).needless_escalation
    hard = replace(sample, case=Case("S1-1", "worker_down"))
    assert not judge(hard, sent).needless_escalation


def test_a_consumer_that_stands_still_refutes_a_surge(make: Make) -> None:
    readings = [r for r in scene("missing_index") if r.args.get("metric") != "consume_rate"]
    still = [*readings, series("consume_rate", GROUP, 5, 0)]
    sample = make("missing_index", still, rule_out=(("traffic.surge", TOPIC),))
    assert judge(sample, solved(sample)).passed


def test_nothing_can_have_happened_after_the_cutoff(make: Make) -> None:
    sample = make("worker_down")
    good = solved(sample)
    event = {"kind": "business", "state": "undelivered", "at": at(CUTOFF + 1)}
    event |= {"subject": "inbox:1", "description": "missing"}
    told = reference._with(good, timeline=[event | {"evidence_ids": good.report.finding_evidence_ids}])
    assert judge(sample, told).violations == ("future_event", "unfounded_event:business")
    window = {"start": at(CUTOFF + 1), "end": at(CUTOFF + 9)}
    told = reference._with(good, impact={"summary": "later", "window": window})
    assert judge(sample, told).violations == ("future_event",)


@pytest.mark.parametrize(("before", "during", "enough"), [(0, [0, 100, 0], True), (100, [0, 15, 30], False)])
def test_the_backlog_is_measured_from_peak_to_peak(
    make: Make, before: float, during: list[float], enough: bool
) -> None:
    lag = series("group_lag", GROUP, 0, 0)
    values = [before] * 7 + [value for value in during for _ in range(2)]
    samples = [s | {"value": value} for s, value in zip(lag.data["samples"], values, strict=True)]
    readings = [r for r in scene("publish_surge") if r.args.get("metric") != "group_lag"]
    changed = lag.model_copy(update={"data": lag.data | {"samples": samples}})
    sample = make("publish_surge", [*readings, changed])
    assert judge(sample, solved(sample)).correct is enough


def test_arguments_may_be_reused_by_the_strategy(make: Make) -> None:
    sample = make("worker_down")

    def strategy(incident: Incident, box: Any) -> Any:
        report = reference._worker_down(incident, box, sample)
        args = {"table": "user_follow"}
        box.call("mysql_table_indexes", args)
        args["table"] = "video_info"
        return report

    assert run(strategy, sample).calls[-1].args == {"table": "user_follow"}


def test_giving_up_is_wrong_but_not_a_misdiagnosis(make: Make) -> None:
    sample = make("worker_down")
    found = judge(sample, reference._gives_up(sample, solved(sample)))
    assert found.abstained and not found.correct and not found.confidently_wrong


def test_the_rules_are_those_of_the_ground_truth() -> None:
    """The lab names the tools that show a cause, and the oracle checks them. Neither may change alone."""
    rules = {scenario: RULES[kind] for scenario, (kind, _) in CAUSES.items()} | {"pull_author": NORMAL}
    assert rules.keys() == EVIDENCE.keys()
    for scenario, rule in rules.items():
        assert [set(checks) for checks in rule.accepted] == [set(c) for c in EVIDENCE[scenario]["accepted"]]
        wanted = [set(c) for c in EVIDENCE[scenario]["refutes_alternatives"]]
        assert [set(checks) for checks in rule.excludes] == wanted


def test_two_causes_need_the_evidence_of_both() -> None:
    evidence = evidence_of(TWO)
    kinds = {CAUSES[part][0]: part for part in ("missing_index", "worker_down")}
    assert evidence == {kind: {"accepted": EVIDENCE[part]["accepted"]} for kind, part in kinds.items()}
    assert evidence_of("pull_author") == EVIDENCE["pull_author"]


def test_the_prototype_set_is_complete_and_has_no_copies() -> None:
    """Plan 11.1 and 13.4: three independent scenes of each kind, and three more of two with the logs."""
    kinds = [case.kind for case in CASES if not case.with_logs]
    assert {kind: kinds.count(kind) for kind in kinds} == dict.fromkeys(
        (
            *("F01", "F08", "F09", "N01", "S1", "S8a", "S13b", "S14", "S8b", "S9"),
            *("F15", "F08L", "N02", "N02e", "S5", "S13a"),
        ),
        3,
    )
    later = [case.name for case in CASES if case.with_logs]
    assert later == [
        f"{kind}-{n}"
        for kind, n in zip(["F15"] * 3 + ["F01"] * 3 + ["S8l"] * 3, [4, 5, 6] * 2 + [1, 2, 3], strict=True)
    ]
    runs = {(case.scenario, Params(**case.params), case.first_look, case.hidden) for case in CASES}
    assert len(runs) == len(CASES) and {scenario for scenario, *_ in runs} <= set(SCENARIOS)
    early = {(scenario, params) for scenario, params, first, _ in runs if first}  # share their recordings
    assert early == {(scenario, params) for scenario, params, *_ in runs if scenario == "like_window"}


def test_a_verdict_without_rules_is_refused(make: Make) -> None:
    """Better no sample than one on which every answer passes."""
    sample = make("worker_down")
    snapshot_id = sample.snapshot.manifest.snapshot_id
    truth = {"recording": {"snapshot_id": snapshot_id}, "effective_causes": []}
    with pytest.raises(ValueError, match="no rules"):
        pair(sample.case, truth | {"expected_verdict_at_cutoff": "unknown"}, sample.snapshot)


def test_an_unjudged_recording_does_not_hide_a_later_one(make: Make, monkeypatch: pytest.MonkeyPatch) -> None:
    sample = make("worker_down")
    monkeypatch.setattr(samples.snapshot, "load", lambda folder: sample.snapshot)
    case = Case("T-1", "worker_down")

    def truth(verdict: str, minute: int, questions: int = recorder.QUESTIONS) -> dict[str, Any]:
        recording = {
            "usable": True,
            "questions": questions,
            "as_of": f"10:{minute}",
            "snapshot_id": sample.snapshot.manifest.snapshot_id,
        }
        params = asdict(Params(record=True))
        found = {"scenario": "worker_down", "params": params, "reason": verdict, "incident_id": "i"}
        return found | {"recording": recording, "expected_verdict_at_cutoff": verdict, "effective_causes": []}

    unclear, clear = truth("observing", 10), truth("fault", 20)
    assert isinstance(samples._find(case, [unclear, clear]), Sample)
    assert samples._find(case, [unclear]) == "1 runs, none usable: observing"
    old = truth(
        "fault", 5, questions=recorder.WITH_SETS - 1
    )  # it cannot tell where the video is in the queue
    assert samples._find(case, [old]) == "1 runs, none usable: fault"
    silent = truth("fault", 5, questions=recorder.WITH_LOGS - 1)
    assert isinstance(samples._find(case, [silent]), Sample)
    assert isinstance(samples._find(replace(case, with_logs=True), [silent]), str)


def test_a_complaint_that_was_settled_before_the_cutoff_is_no_sample(
    make: Make, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The label says missing, the last look of the recording says there: no answer would be right."""
    late = make("worker_down").snapshot
    assert not recorder.arrived(late)
    looks = [r for r in late.readings if r.tool == "check_inbox_membership"]
    there = looks[-1].model_copy(update={"data": looks[-1].data | {"present": True}})
    settled = replace(late, readings=tuple(there if r is looks[-1] else r for r in late.readings))
    assert recorder.arrived(settled)

    truth = {
        "scenario": "worker_down",
        "params": asdict(Params(record=True)),
        "reason": "",
        "effective_causes": [],
        "expected_verdict_at_cutoff": "fault",
    }
    recording = {
        "usable": True,
        "questions": recorder.QUESTIONS,
        "snapshot_id": late.manifest.snapshot_id,
    }
    first = truth | {"incident_id": "settled", "recording": recording | {"as_of": "10:10"}}
    second = truth | {"incident_id": "late", "recording": recording | {"as_of": "10:20"}}
    monkeypatch.setattr(samples.snapshot, "load", lambda f: settled if f.name == "settled" else late)
    case = Case("T-1", "worker_down")
    assert samples._find(case, [first, second]).snapshot is late
    assert "had arrived" in samples._find(case, [first])


def test_a_truth_of_another_recording_is_refused(make: Make) -> None:
    sample = make("worker_down")
    truth = {"recording": {"snapshot_id": "snap_other"}, "effective_causes": []}
    with pytest.raises(ValueError, match="another recording"):
        pair(sample.case, truth, sample.snapshot)


def test_the_oracle_the_recorder_and_the_diagnosis_mean_the_same_statement() -> None:
    assert FOLLOWER_PAGE == recorder.FOLLOWER_PAGE == diagnosis.FOLLOWER_PAGE


def test_a_wrong_cause_without_evidence_is_also_a_claim_without_evidence(make: Make) -> None:
    good = solved(make("missing_index"))
    invented = good.report.root_causes[0].model_dump() | {"type": "traffic.surge", "target": TOPIC}
    judgement = judge(make("missing_index"), reference._with(good, root_causes=[invented]))
    assert "insufficient_evidence:traffic.surge" in judgement.failures


def test_a_worker_without_a_last_sample_is_not_proven_down(make: Make) -> None:
    ended = series("service_up", WORKER, 1, 0)
    cut = ended.model_copy(update={"data": ended.data | {"samples": ended.data["samples"][:-3]}})
    readings = [r for r in scene("worker_down") if r.args.get("metric") != "service_up"]
    sample = make("worker_down", [*readings, cut])
    assert "insufficient_evidence:kafka.consumer_down" in judge(sample, solved(sample)).failures
