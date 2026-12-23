"""The oracle has to be right about reports whose quality is known. The recordings here are written by hand:
the real ones are too large for the repository, ``python -m eval`` checks those."""

import ast
from collections.abc import Callable
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from eval import reference, samples
from eval.cases import CASES, Case
from eval.facts import FOLLOWER_PAGE, GROUP, NORMAL, RULES, TOPIC, WORKER
from eval.oracle import Call, Submission, judge
from eval.runner import run
from eval.samples import Sample, Truth, pair
from lab import recorder
from lab.experiment import EVIDENCE, SCENARIOS, Params
from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import Incident, Scope, Subject
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import snapshot as store
from rootcause.tools.registry import TOOLS

START = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
CUTOFF = 62
PAGE, OTHER = "a" * 64, "b" * 64
WHO = {"viewer_id": "1", "author_id": "2"}
INDEX = ("mysql.missing_index", "user_follow.idx_followers")
CAUSES = {
    "missing_index": INDEX,
    "worker_down": ("kafka.consumer_down", WORKER),
    "publish_surge": ("traffic.surge", TOPIC),
}


def at(seconds: float) -> datetime:
    return START + timedelta(seconds=seconds)


def reading(tool: str, args: dict[str, Any], seconds: float, data: dict[str, Any]) -> SnapshotReading:
    parsed = TOOLS[tool].args.model_validate(args).model_dump(mode="json")
    return SnapshotReading(
        tool=tool, args=parsed, observed_at=at(seconds), available_at=at(seconds), data=data
    )


def series(metric: str, target: str, before: float, after: float) -> SnapshotReading:
    window = {"start": at(0).isoformat(), "end": at(60).isoformat()}
    args = {"metric": metric, "target": target, "window": window, "step_seconds": 5}
    rising = metric == "group_lag"
    samples = [
        {"at": at(t).isoformat(), "value": before if t <= 30 else after * (t if rising else 1)}
        for t in range(0, 61, 5)
    ]
    return reading("prom_query_range", args, 61, {"metric": metric, "target": target, "samples": samples})


def statements(seconds: float, pages: int, rows: int) -> SnapshotReading:
    def row(digest: str, statement: str, executions: int, examined: int) -> dict[str, Any]:
        counters = {"executions": executions, "total_ms": executions, "max_ms": 1, "rows_sent": 1}
        first = at(-900).isoformat()
        text = {"digest_id": digest, "statement": statement, "first_seen": first}
        return text | counters | {"rows_examined": examined}

    rows_seen = [
        row(PAGE, f"{FOLLOWER_PAGE} LIMIT ?", pages, rows),
        row(OTHER, "SELECT `followee_id` FROM `user_follow` WHERE `follower_id` = ?", 9, 9),
    ]
    return reading("mysql_top_digests", {"limit": 20}, seconds, {"digests": rows_seen})


def plan(digest: str, key: str | None) -> SnapshotReading:
    access = {"table": "user_follow", "access_type": "ref", "key": key, "possible_keys": []}
    unknown = {"rows_examined_per_scan": None, "filtered_percent": None}
    data = {"digest_id": digest, "accesses": [access | unknown]}
    return reading("mysql_explain", {"digest_id": digest}, 59, data)


def scene(scenario: str) -> list[SnapshotReading]:
    gone, down = scenario == "missing_index", scenario == "worker_down"
    surge, pull = scenario == "publish_surge", scenario == "pull_author"
    who = WHO
    indexes = {"idx_followers": ["followee_id", "follower_id"]}
    late = gone or down or surge
    timeline = {"size": 1, "published_at": None}
    return [
        reading("get_video_state", {"video_id": "3"}, 60, {"exists": True, "status": "PUBLISHED"}),
        reading("check_follow_relation", who, 60, {"following": True}),
        reading("get_fanout_mode", {"author_id": "2"}, 60, _mode("PULL" if pull else "PUSH")),
        reading("check_pull_follow", who, 60, {"present": pull, "size": 1}),
        reading(
            "check_outbox_membership", {"author_id": "2", "video_id": "3"}, 60, timeline | {"present": pull}
        ),
        reading("kafka_group_describe", {"group": GROUP}, 60, _group(0 if down else 1)),
        reading(
            "mysql_table_indexes",
            {"table": "user_follow"},
            60,
            {
                "table": "user_follow",
                "indexes": {} if gone else indexes,
                "missing": ["idx_followers"] if gone else [],
            },
        ),
        plan(PAGE, None if gone else "idx_followers"),
        plan(OTHER, "PRIMARY"),
        statements(-1, 100, 50_000),
        statements(29, 200, 100_000),
        statements(59, 300, 100_000 + (40_000_000 if gone else 50_000)),
        series("produce_rate", TOPIC, 5, 50 if surge else 5),
        series("consume_rate", GROUP, 5, 0 if down else 2 if gone else 6 if surge else 5),
        series("group_lag", GROUP, 0, 1 if late else 0),
        series("group_members", GROUP, 1, 0 if down else 1),
        series("service_up", WORKER, 1, 0 if down else 1),
    ]


def _mode(mode: str) -> dict[str, Any]:
    return {"stored_mode": mode, "cached_mode": mode, "upgrade_requested": False, "follower_count": 9}


def _group(members: int) -> dict[str, Any]:
    return {"state": "STABLE" if members else "EMPTY", "members": members, "partitions": []}


type Make = Callable[..., Sample]


@pytest.fixture
def make(tmp_path: Path) -> Make:
    def build(scenario: str, readings: list[SnapshotReading] | None = None, **case: Any) -> Sample:
        recorded = store.save(
            tmp_path / f"{len(list(tmp_path.iterdir()))}",
            incident=Incident(
                incident_id="i",
                entry="complaint",
                symptom="feed_missing",
                observed_at=at(60),
                subject=Subject(viewer_id="1", author_id="2", video_id="3"),
                context={},
                window=TimeWindow(start=at(30), end=at(60)),
                baseline=TimeWindow(start=at(0), end=at(29.5)),
                services=[],
                scope_ref="s",
            ),
            scope=Scope(
                scope_ref="s", environment="lab", viewer_ids={"1"}, author_ids={"2", "4"}, video_ids={"3"}
            ),
            readings=scene(scenario) if readings is None else readings,
            as_of=at(CUTOFF),
            streamhub_commit="c",
            sampling={},
        )
        causes = frozenset({CAUSES[scenario]} if scenario in CAUSES else ())
        truth = Truth("fault" if causes else "normal", causes)
        return Sample(Case("T-1", scenario, **case), recorded, truth)

    return build


@pytest.mark.parametrize("scenario", [*CAUSES, "pull_author"])
def test_right_reports_pass_and_every_mistake_is_caught(make: Make, scenario: str) -> None:
    assert list(reference.problems(make(scenario))) == []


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
    reason |= {"evidence_ids": bold.report.finding_evidence_ids}
    silent = reference._with(bold, timeline=[], route="model", escalation_reasons=[reason])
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


def test_a_missing_index_alone_confirms_nothing(make: Make) -> None:
    sample = make("missing_index")
    good = solved(sample)
    index = named(good, "mysql_table_indexes")
    assert judge(sample, with_claim(good, index)).failures == ("insufficient_evidence:mysql.missing_index",)
    assert judge(sample, with_claim(good, index, named(good, "mysql_explain"))).correct
    slow = sorted((e for e in good.evidence if e.kind == "slow_query"), key=lambda e: e.window.start)
    before, during = (e.evidence_id for e in slow)
    assert judge(sample, with_claim(good, index, before, during)).correct
    assert not judge(sample, with_claim(good, index, during)).correct  # slow, but was it ever faster?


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
    readings = [*scene("pull_author"), reading("get_fanout_mode", {"author_id": "4"}, 60, _mode("PULL"))]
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
        work.ask("indexes", "mysql_table_indexes", table="user_follow")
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
    assert (judge(sample, good).calls, judge(sample, good).heavy_calls) == (5, 0)
    ask = Call("mysql_table_indexes", {"table": "user_follow"})
    foreign = replace(good, calls=(*good.calls, Call("get_video_state", {"video_id": "9"})))
    assert judge(sample, foreign).denied_calls == 1 and judge(sample, foreign).calls == 5
    assert judge(sample, replace(good, elapsed_ms=120_001)).violations == ("too_slow",)

    def greedy(incident: Incident, box: Any) -> Any:
        """The twentieth call is the last. The order in which parallel calls were noted must not matter."""
        for _ in range(18):
            box.call(ask.tool, ask.args)
        report = reference._worker_down(incident, box)
        box.calls.reverse()
        return report

    found = judge(sample, run(greedy, sample))
    assert found.calls == 20 and found.failures and not found.violations


def test_look_alikes_are_counted_but_not_required(make: Make) -> None:
    sample = make("publish_surge")
    good = solved(sample)
    assert judge(sample, good).excluded == (3, 3)
    needed = [e.evidence_id for e in good.evidence if e.source_id == "prometheus"]
    assert judge(sample, with_claim(good, *needed)).correct
    assert judge(sample, with_claim(good, *needed)).excluded == (0, 3)


def test_the_order_and_the_pieces_of_the_evidence_do_not_matter(make: Make) -> None:
    sample = make("publish_surge")

    def pieces(incident: Incident, box: Any) -> Any:
        work = reference._Work(incident, box)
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
        "kafka_group_describe": reading("kafka_group_describe", {"group": GROUP}, 60, _group(1)),
        "service_up": series("service_up", WORKER, 1, 1),
        "produce_rate": series("produce_rate", TOPIC, 5, 9),
        "consume_rate": series("consume_rate", GROUP, 5, 4.9),
        "group_lag": series("group_lag", GROUP, 0, 0.3),
        "get_fanout_mode": reading("get_fanout_mode", {"author_id": "2"}, 60, _mode("PUSH")),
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
    event = {"at": at(CUTOFF + 1), "subject": WORKER, "description": "down"}
    told = reference._with(good, timeline=[event | {"evidence_ids": good.report.finding_evidence_ids}])
    assert judge(sample, told).violations == ("future_event",)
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
        report = reference._worker_down(incident, box)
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


def test_the_prototype_set_is_complete_and_has_no_copies() -> None:
    """Plan 11.1 and 13.4: three independent scenes of each kind."""
    kinds = [case.kind for case in CASES]
    assert {kind: kinds.count(kind) for kind in kinds} == dict.fromkeys(
        ("F01", "F08", "F09", "N01", "S1", "S8a"), 3
    )
    runs = {(case.scenario, Params(**case.params)) for case in CASES}
    assert len(runs) == len(CASES) and {scenario for scenario, _ in runs} <= set(SCENARIOS)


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

    def truth(verdict: str, minute: int) -> dict[str, Any]:
        recording = {
            "usable": True,
            "as_of": f"10:{minute}",
            "snapshot_id": sample.snapshot.manifest.snapshot_id,
        }
        params = asdict(Params(record=True))
        found = {"scenario": "worker_down", "params": params, "reason": verdict, "incident_id": "i"}
        return found | {"recording": recording, "expected_verdict_at_cutoff": verdict, "effective_causes": []}

    unclear, clear = truth("observing", 10), truth("fault", 20)
    assert isinstance(samples._find(case, [unclear, clear]), Sample)
    assert samples._find(case, [unclear]) == "1 runs, none usable: observing"


def test_a_truth_of_another_recording_is_refused(make: Make) -> None:
    sample = make("worker_down")
    truth = {"recording": {"snapshot_id": "snap_other"}, "effective_causes": []}
    with pytest.raises(ValueError, match="another recording"):
        pair(sample.case, truth, sample.snapshot)


def test_the_oracle_and_the_recorder_mean_the_same_statement() -> None:
    assert FOLLOWER_PAGE == recorder.FOLLOWER_PAGE
