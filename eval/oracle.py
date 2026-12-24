"""Judges a finished report against the ground truth and the recording.

Nothing the report says about its evidence is believed. The oracle repeats the calls of the run on the
recording, which also cannot answer from after the cutoff, and only counts evidence that comes out again.
Free text (``finding``, ``explanation``) is not judged.
"""

from collections.abc import Callable, Collection, Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isclose
from typing import Any

from pydantic import JsonValue

from eval.cases import LIMIT
from eval.facts import (
    FOLLOWER_PAGE,
    PATHS,
    REFUTES,
    SUFFERS,
    WORKER,
    Fact,
    Facts,
    Line,
    Logged,
    Shown,
    confirmed,
    excluded,
    needs,
    only_unrelated_changes,
)
from eval.samples import Sample
from rootcause.contracts.base import Budget, ErrorCode
from rootcause.contracts.diagnosis import (
    LogPattern,
    RootCauseClaim,
    RootCauseReport,
    RuledOut,
    SlowQuery,
    TimelineEvent,
)
from rootcause.contracts.evidence import Evidence
from rootcause.resources import INVENTORY
from rootcause.resources.inventory import UnknownTargetError
from rootcause.tools import models as m
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox

INDEX = "mysql.missing_index"
RECHECK = timedelta(seconds=60)  # whoever still observes has to look again by then
TOLD = 10  # changes; how many more there are has to be said, too
TOLD_LINES = 5  # patterns of the log; the same


@dataclass(frozen=True)
class Call:
    tool: str
    args: dict[str, JsonValue]


@dataclass(frozen=True)
class Submission:
    """What a run leaves behind. The runner writes it, not the agent."""

    run_id: str
    report: RootCauseReport
    calls: tuple[Call, ...]  # without those the budget refused
    evidence: tuple[Evidence, ...]
    budget_left: Budget
    elapsed_ms: int


@dataclass(frozen=True)
class Judgement:
    case: str
    verdict: str
    expected_verdict: str
    failures: tuple[str, ...]  # why the conclusion does not count as right
    violations: tuple[str, ...]  # of rules that hold for every run, whatever it concludes
    unmet: tuple[str, ...]  # what the case expects on top of a right conclusion
    found: int  # true causes that were claimed
    claimed: int
    expected: int
    top1: bool  # the first cause is a true one
    confident: bool  # at least one cause is claimed with high confidence
    confidently_wrong: bool
    needless_escalation: bool  # a case for the rules went to the model; reported, not part of passing
    excluded: tuple[int, int]  # look-alikes ruled out by evidence, of how many
    calls: int
    heavy_calls: int
    denied_calls: int  # refused before anything was read

    @property
    def correct(self) -> bool:
        return not self.failures and not self.violations

    @property
    def passed(self) -> bool:
        """Also did what makes the case more than a simple one: S1 and S8a are only solved with this."""
        return self.correct and not self.unmet

    @property
    def abstained(self) -> bool:
        return self.verdict == "unknown" and self.expected_verdict != "unknown"


# Of a business event: the tool that shows it, its subject, and when it was. False: it was not.
STATES: dict[str, tuple[str, str, str, Callable[[Any, datetime], Any]]] = {
    "published": ("get_video_state", "video", "video_id", lambda d, seen: d.published_at),
    "followed": ("check_follow_relation", "user", "viewer_id", lambda d, seen: d.following and d.since),
    "undelivered": ("check_inbox_membership", "inbox", "viewer_id", lambda d, seen: not d.present and seen),
    "pull_entry_missing": (
        "check_pull_follow",
        "pull_follow",
        "viewer_id",
        lambda d, seen: not d.present and seen,
    ),
    "like_unconfirmed": (
        "get_compensation_status",
        "user",
        "viewer_id",
        lambda d, seen: d.viewer_waits and d.viewer_since,
    ),
    "like_unstored": (
        "get_like_consistency",
        "user",
        "viewer_id",
        lambda d, seen: d.viewer_cached and d.viewer_stored is False and seen,
    ),
}


def judge(sample: Sample, submission: Submission) -> Judgement:
    report, truth, incident = submission.report, sample.truth, sample.snapshot.incident
    again, path = _Repeated(sample, submission), PATHS[incident.symptom]
    claims = {(claim.type, claim.target): claim for claim in report.root_causes}
    failures: list[str] = []
    if report.verdict != truth.verdict:
        failures.append(f"wrong_verdict:{report.verdict}")
    for kind, target in sorted(claims.keys() - truth.causes):
        same_type = any(kind == true_kind for true_kind, _ in truth.causes)
        failures.append(f"{'wrong_target' if same_type else 'false_cause'}:{kind}/{target}")
    missed = truth.causes - claims.keys()
    if sample.case.partial and claims.keys() & truth.causes:
        missed = {cause for cause in missed if cause[0] not in report.candidates}
    failures += [f"missed_cause:{kind}" for kind, _ in sorted(missed)]
    failures += [
        f"insufficient_evidence:{kind}"
        for (kind, _), claim in sorted(claims.items())
        if kind not in path.causes or not confirmed(path.causes[kind], again.facts(claim.evidence_ids))
    ]
    needed = path.verdicts.get(report.verdict) if report.verdict == truth.verdict else None
    if needed and not confirmed(needed, again.facts(report.finding_evidence_ids)):
        failures.append(f"insufficient_evidence:{report.verdict}")
    wait = report.recheck_at and report.recheck_at - sample.snapshot.manifest.as_of
    if report.verdict == "observing" and not (wait and timedelta(0) < wait <= RECHECK):
        failures.append("useless_recheck")

    failures += [f"contradiction:{r.type}" for r in report.ruled_out if _rejects(r, claims.keys())]
    # Confirmed, still open and ruled out exclude each other.
    settled = {kind for kind, _ in claims} | {r.type for r in report.ruled_out}
    failures += [f"contradiction:{kind}" for kind in dict.fromkeys(report.candidates) if kind in settled]

    failures += [f"unfounded_symptom:{name}" for name in _unfounded(report, again)]

    violations = again.problems(cited(report))
    if report.business_path != path.name:
        failures.append("wrong_business_path")
    if report.incident_id != incident.incident_id:
        violations.append("wrong_incident")
    told = [event.at for event in report.timeline]
    told += [report.impact.window.end] if report.impact.window else []
    if any(moment > sample.snapshot.manifest.as_of for moment in told):
        violations.append("future_event")
    violations += _misdated(report, again)
    violations += [f"unfounded_query:{q.digest_id[:6]}" for q in report.slow_queries if not _true(q, again)]
    violations += [f"unfounded_log:{p.logger}" for p in report.log_patterns if not _was_logged(p, again)]
    if submission.elapsed_ms > sample.case.budget.wall_ms:
        violations.append("too_slow")

    rules = [path.causes[kind] for kind, _ in sorted(truth.causes)]
    shown = again.facts(cited(report))
    high = {key for key, claim in claims.items() if claim.confidence == "high"}
    return Judgement(
        case=sample.case.name,
        verdict=report.verdict,
        expected_verdict=truth.verdict,
        failures=tuple(failures),
        violations=tuple(violations),
        unmet=tuple(_unmet(sample, report, again)),
        found=len(claims.keys() & truth.causes),
        claimed=len(claims),
        expected=len(truth.causes),
        top1=bool(report.root_causes) and _key(report.root_causes[0]) in truth.causes,
        confident=bool(high),
        confidently_wrong=bool(high - truth.causes),
        needless_escalation=report.route != "rules" and not sample.case.escalates,
        excluded=(sum(excluded(r, shown) for r in rules), sum(len(r.excludes) for r in rules)),
        calls=sample.case.budget.calls - submission.budget_left.calls,
        heavy_calls=sample.case.budget.heavy_calls - submission.budget_left.heavy_calls,
        denied_calls=again.denied,
    )


def supported(sample: Sample, submission: Submission) -> set[str]:
    """The causes that all evidence of a run taken together would confirm, whatever its report says."""
    facts = _Repeated(sample, submission).facts(e.evidence_id for e in submission.evidence)
    path = PATHS[sample.snapshot.incident.symptom]
    return {kind for kind, rules in path.causes.items() if confirmed(rules, facts)}


def _misdated(report: RootCauseReport, again: "_Repeated") -> Iterable[str]:
    """Each event has to happen when the evidence it cites says so. An anomaly may not be told to begin later
    or more exactly than the samples show, nor a change to lie on the wrong side of it."""
    for event in report.timeline:
        facts = again.facts(event.evidence_ids)
        if event.kind == "anomaly":
            right = any(
                _tells_of(event, s) and _allows(s.after, event.after) for s in facts.anomalies(again.all)
            )
        elif event.kind == "change":
            right = any(_logged(event, c) for c in facts.changes)
        else:
            right = again.shows(event)
        if not right:
            yield f"unfounded_event:{event.kind}"
    # What the run has seen counts here, whether the report tells of it or not.
    seen = again.all.anomalies(again.all)
    for change in (event for event in report.timeline if event.kind == "change"):
        late = any(change.at > shown.at for shown in seen)
        early = bool(seen) and all(shown.after and change.at <= shown.after for shown in seen)
        if change.relation is None and (seen or report.verdict != "normal"):
            yield "no_order"
        elif (change.relation == "after" and not late) or (change.relation == "before" and not early):
            yield "wrong_order"


def _names(report: RootCauseReport, claim: RootCauseClaim, again: "_Repeated") -> bool:
    """Whether the report says that the query of the fan-out suffers, and which columns lack an index. It has
    to be the very query that the evidence of the claim is about: plan and cost of two do not add up. Costs
    that are cited have to show it slow, in rows and in time."""
    table, _, index = claim.target.partition(".")
    cited = again.facts(claim.evidence_ids)
    planned = {plan.digest_id for plan in cited.of("mysql_explain")}
    grown = cited.grown()
    about = [planned] if planned else []
    if grown:
        about.append({digest for digest, cost in grown.items() if cost.slow})
    wanted = (table, list(INVENTORY.tables[table][index]))
    return any(
        q.lacks_index
        and (q.table, q.lookup_columns) == wanted
        and q.statement == FOLLOWER_PAGE
        and about
        and all(q.digest_id in digests for digests in about)
        for q in report.slow_queries
    )


def _true(told: SlowQuery, again: "_Repeated") -> bool:
    facts = again.facts(told.evidence_ids)
    seen = facts.grown().get(told.digest_id)
    if seen is None or not seen.slow:
        return False
    if (told.statement, told.executions) != (seen.during.statement, seen.during.executions):
        return False
    costs = (told.rows_before, told.rows_during, told.ms_before, told.ms_during)
    if not all(isclose(a, b, rel_tol=1e-6) for a, b in zip(costs, (*seen.rows, *seen.ms), strict=True)):
        return False
    wanted = needs(told.statement)
    if wanted is None:
        return told.table is None
    if (told.table, tuple(told.lookup_columns)) != (wanted.table, wanted.columns):
        return False
    # What the run knew has to be told, and only what the cited evidence shows.
    known = [wanted.lacks(d.indexes.values()) for d in again.all.of("mysql_table_indexes", table=told.table)]
    cited = [wanted.lacks(d.indexes.values()) for d in facts.of("mysql_table_indexes", table=told.table)]
    if told.lacks_index is None:
        return not known or known[-1] is None
    return bool(cited) and cited[-1] is told.lacks_index


def _line(told: LogPattern) -> Line:
    return told.service, told.level, told.logger, told.pattern, told.exception


def _was_logged(told: LogPattern, again: "_Repeated") -> bool:
    shown = again.facts(told.evidence_ids).logged().get(_line(told))
    return shown == Logged(told.before, told.during, told.at_least, told.first_at)


def _tells_of(event: TimelineEvent, shown: Shown) -> bool:
    told = (event.metric, event.subject, event.at, event.until)
    return told == (shown.metric, shown.target, shown.at, shown.until)


def _logged(event: TimelineEvent, change: m.Change) -> bool:
    told = (event.at, event.subject, event.description)
    return told == (change.at, change.service, f"{change.kind}：{change.summary}")


def _untold(report: RootCauseReport, again: "_Repeated") -> Iterable[str]:
    """What the run has seen and the report keeps to itself."""
    if any(not any(_tells_of(e, s) for e in report.timeline) for s in again.all.anomalies(again.all)):
        yield "untold_event:anomaly"
    slow = {digest for digest, grown in again.all.grown().items() if grown.slow}
    if slow != {q.digest_id for q in report.slow_queries}:
        yield "untold_query"
    logged = again.all.logged()
    listed = {_line(p) for p in report.log_patterns}
    if len(listed) + report.omitted_log_patterns != len(logged) or len(listed) < min(len(logged), TOLD_LINES):
        yield "untold_log"
    for service in sorted(again.all.cut_logs()):
        if not any("日志" in note and (service in note or "loki" in note) for note in report.unknowns):
            yield f"untold_log_gap:{service}"
    known = again.all.changes
    changes = [e for e in report.timeline if e.kind == "change"]
    # By their times: of two at the same moment either may be the tenth.
    if sorted(e.at for e in changes) != sorted(c.at for c in known[:TOLD]):
        yield "untold_event:change"
    if report.omitted_changes != len(known) - len(changes):
        yield "untold_event:more_changes"


def _allows(true: datetime | None, told: datetime | None) -> bool:
    """Less exact than possible is no mistake."""
    return told is None or (true is not None and told <= true)


def _unfounded(report: RootCauseReport, again: "_Repeated") -> Iterable[str]:
    """Paths that are said to suffer, too, without evidence that the claimed cause reaches them. Only a worker
    that stopped can: it runs the consumers of all of them."""
    ids = [
        i for c in report.root_causes if _key(c) == ("kafka.consumer_down", WORKER) for i in c.evidence_ids
    ]
    for name in report.impact.affected:
        if name != report.business_path and not (name in SUFFERS and SUFFERS[name](again.facts(ids))):
            yield name


def _rejects(entry: RuledOut, claimed: Collection[tuple[str, str]]) -> bool:
    target = entry.target
    with suppress(UnknownTargetError):  # the contracts let a rejected target be anything
        target = target and INVENTORY.canonical_target(entry.type, target)
    return any(entry.type == kind and target in (None, true) for kind, true in claimed)


def _key(claim: RootCauseClaim) -> tuple[str, str]:
    return claim.type, claim.target


def cited(report: RootCauseReport) -> list[str]:
    """Every evidence id anywhere in the report, once."""
    parts = (*report.root_causes, *report.ruled_out, *report.timeline, *report.escalation_reasons)
    ids = [*report.finding_evidence_ids, *(i for part in parts for i in part.evidence_ids)]
    ids += [i for found in (*report.slow_queries, *report.log_patterns) for i in found.evidence_ids]
    return list(dict.fromkeys(ids))


def _unmet(sample: Sample, report: RootCauseReport, again: "_Repeated") -> Iterable[str]:
    case = sample.case
    order = ("low", "medium", "high")
    if any(order.index(c.confidence) > order.index(case.top_confidence) for c in report.root_causes):
        yield "overconfident"
    for source in case.hidden:
        if source not in again.gaps(cited(report)):  # a claim without having asked does not count
            yield f"missing_source_not_named:{source}"
    for kind, _ in sorted(sample.truth.possible):
        if kind not in report.candidates:
            yield f"candidate_not_named:{kind}"
    yield from (f"symptom_not_attributed:{name}" for name in case.also if name not in report.impact.affected)
    if case.log and not any(
        (p.service, p.logger) == case.log[:2] and case.log[2] in p.pattern for p in report.log_patterns
    ):
        yield f"log_not_told:{case.log[1]}"
    yield from _untold(report, again)
    for claim in report.root_causes:
        if claim.type == INDEX and not _names(report, claim, again):
            yield f"index_not_named:{claim.target}"
    for claim in report.root_causes:
        if only_unrelated_changes(claim.type, again.facts(claim.evidence_ids)):
            yield f"unrelated_change_cited:{claim.type}"
    for kind, target in case.rule_out:
        entries = [r for r in report.ruled_out if r.type == kind and r.target == target]
        ids = [i for entry in entries for i in entry.evidence_ids]
        if not REFUTES[kind, target](again.facts(ids)):
            yield f"not_ruled_out:{kind}"


class _Repeated:
    """The calls of a run, made once more by the oracle."""

    def __init__(self, sample: Sample, submission: Submission) -> None:
        recorded = sample.snapshot
        self._incident = recorded.incident
        self._as_of = recorded.manifest.as_of
        self._claimed = {e.evidence_id: e for e in submission.evidence}
        self._facts: dict[str, Fact] = {}
        self._statements = {
            row.digest_id: row.statement
            for reading in recorded.readings
            if reading.tool == "mysql_top_digests" and reading.data
            for row in m.DigestList.model_validate(reading.data).digests
        }
        # The run was held to the budget. It must not bind here: the order of the calls may differ.
        plenty = Budget(calls=1000, heavy_calls=1000, tokens=0, wall_ms=LIMIT.wall_ms)
        box = Toolbox(
            run_id=submission.run_id,
            scope=recorded.scope,
            window=recorded.incident.window,
            baseline=recorded.incident.baseline,
            budget=BudgetMeter(plenty, clock=lambda: 0.0),
            backend=ReplayBackend(recorded, unavailable=sample.case.hidden),
        )
        self.denied = 0
        for call in submission.calls:
            result: Any = box.call(call.tool, call.args)
            if result.ok:
                args = TOOLS[call.tool].args.model_validate(call.args)
                for i in result.evidence_ids:
                    seen = box.evidence[i].observed_at
                    self._facts[i] = Fact(call.tool, args, result.data, seen, box.evidence[i].complete)
            elif result.error.code is ErrorCode.SCOPE_DENIED:
                self.denied += 1
        self._evidence = box.evidence

    def facts(self, ids: Iterable[str]) -> Facts:
        """Gaps and evidence that could not be repeated show nothing."""
        found = [self._facts[i] for i in ids if i in self._facts]
        return Facts(found, self._incident, self._as_of, self._statements)

    @property
    def all(self) -> Facts:
        return self.facts(self._facts)

    def shows(self, event: TimelineEvent) -> bool:
        """Whether the evidence of a business event shows this very state, of the viewer and the video of the
        complaint, at that time."""
        tool, what, who, when = STATES[event.state or ""]
        s = self._incident.subject
        if event.subject != f"{what}:{getattr(s, who)}":
            return False
        return any(
            fact.tool == tool
            and all(getattr(s, name) == value for name, value in dict(fact.args).items() if hasattr(s, name))
            and event.at == when(fact.data, fact.observed_at)
            for fact in (self._facts[i] for i in event.evidence_ids if i in self._facts)
        )

    def gaps(self, ids: Iterable[str]) -> set[str]:
        """The sources that these pieces of evidence report as unavailable."""
        found = [self._evidence[i] for i in ids if i in self._evidence]
        return {e.source_id for e in found if e.kind == "source_unavailable"}

    def problems(self, ids: Iterable[str]) -> list[str]:
        result = []
        for i in ids:
            claimed, real = self._claimed.get(i), self._evidence.get(i)
            if claimed and max(claimed.observed_at, claimed.available_at) > self._as_of:
                result.append(f"future_evidence:{i}")
            elif real is None:
                result.append(f"untraceable_evidence:{i}")
            elif claimed is None or _content(claimed) != _content(real):
                result.append(f"altered_evidence:{i}")
        return result


def _content(evidence: Evidence) -> dict[str, Any]:
    return evidence.model_dump(exclude={"produced_by"})  # the order of parallel calls may differ
