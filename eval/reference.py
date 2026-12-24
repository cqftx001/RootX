"""Reports that are right by construction, and ways to get them wrong. They know the answer, so they measure
nothing about an agent: they check the oracle, which has to accept the former and reject the latter."""

import hashlib
from collections.abc import Callable, Iterator
from dataclasses import asdict, replace
from datetime import timedelta
from typing import Any

from eval.facts import (
    FOLLOW_GROUP,
    FOLLOWER_PAGE,
    GROUP,
    LIKE_GROUP,
    PATHS,
    TOPIC,
    WORKER,
    Fact,
    Facts,
)
from eval.oracle import INDEX, TOLD, TOLD_LINES, Submission, cited, judge, supported
from eval.runner import Strategy, run
from eval.samples import Sample
from rootcause.contracts.base import Budget, TimeWindow
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.evidence import Evidence
from rootcause.contracts.incident import Incident
from rootcause.resources import INVENTORY
from rootcause.tools.models import METRIC_GRID
from rootcause.tools.registry import TOOLS
from rootcause.tools.toolbox import Toolbox

ROOMY = Budget(calls=30, heavy_calls=2, tokens=0, wall_ms=120_000)  # to look at everything


class _Work:
    """Makes calls and remembers the evidence by a short name."""

    def __init__(self, incident: Incident, box: Toolbox) -> None:
        self.incident, self.box = incident, box
        self.ids: dict[str, str] = {}
        self.facts: dict[str, Fact] = {}

    def ask(self, name: str, tool: str, **args: Any) -> Any:
        result = self.box.call(tool, args)
        if result.evidence_ids:
            i = self.ids[name] = result.evidence_ids[0]
            if result.ok:
                parsed = TOOLS[tool].args.model_validate(args)
                known = self.box.evidence[i]
                self.facts[i] = Fact(tool, parsed, result.data, known.observed_at, complete=known.complete)
        return result.data

    def both(self, name: str, tool: str, **args: Any) -> list[Any]:
        incident = self.incident
        return [
            self.ask(f"{name}_{when}", tool, window=_json(window), **args)
            for when, window in (("before", incident.baseline), ("during", incident.window))
        ]

    def rate(self, name: str, metric: str, target: str) -> None:
        self.both(name, "prom_query_range", metric=metric, target=target, step_seconds=METRIC_GRID)

    def timeline(self) -> Iterator[dict[str, Any]]:
        """Everything that the calls have shown to happen."""
        known = Facts(self.facts.values(), self.incident, self.box.now(), {})
        for shown in known.anomalies(known):
            named = (shown.metric, shown.target)
            ids = [
                i
                for i, f in self.facts.items()
                if f.tool == "prom_query_range" and (f.args.metric, f.args.target) == named
            ]
            event = {"kind": "anomaly", "at": shown.at, "after": shown.after, "until": shown.until}
            event |= {"open_start": shown.after is None, "metric": shown.metric, "subject": shown.target}
            yield event | {"description": "reference", "evidence_ids": ids}
        logs = [i for i, f in self.facts.items() if f.tool == "change_log"]
        for c in known.changes[:TOLD]:
            event = {"kind": "change", "at": c.at, "relation": "unclear", "subject": c.service}
            yield event | {"description": f"{c.kind}：{c.summary}", "evidence_ids": logs}

    def slow_queries(self) -> Iterator[dict[str, Any]]:
        known = Facts(self.facts.values(), self.incident, self.box.now(), {})
        indexes = [d.indexes.values() for d in known.of("mysql_table_indexes", table="user_follow")]
        for digest, grown in known.grown().items():
            if not grown.slow:
                continue
            now = grown.during
            query = {"digest_id": digest, "statement": now.statement, "executions": now.executions}
            query |= {"rows_before": grown.rows[0], "rows_during": grown.rows[1]}
            query |= {"ms_before": grown.ms[0], "ms_during": grown.ms[1]}
            if now.statement == FOLLOWER_PAGE and indexes:
                query |= {"table": "user_follow", "lookup_columns": ["followee_id", "follower_id"]}
                query["lacks_index"] = not any(columns[0] == "followee_id" for columns in indexes[-1])
            yield query | {"evidence_ids": self.cite("statements", "indexes")}

    def log_patterns(self) -> dict[str, Any]:
        known = Facts(self.facts.values(), self.incident, self.box.now(), {})
        told = [
            dict(zip(("service", "level", "logger", "pattern", "exception"), line, strict=True))
            | asdict(seen)
            | {"evidence_ids": self.cite(line[0])}
            for line, seen in known.logged().items()
        ]
        # The one that the case asks for has to be among those that are listed.
        told.sort(key=lambda p: (p["level"] != "ERROR", -p["during"]))
        return {"log_patterns": told[:TOLD_LINES], "omitted_log_patterns": len(told[TOLD_LINES:])}

    def cite(self, *names: str) -> list[str]:
        return [i for name, i in self.ids.items() if name in names or name.rpartition("_")[0] in names]


def _json(window: TimeWindow) -> dict[str, Any]:
    return window.model_dump(mode="json")


def right(sample: Sample) -> Strategy:
    causes = sorted(sample.truth.causes)
    if sample.truth.verdict == "unknown":
        return lambda i, b: _undecidable(i, b, sample)
    if _about_likes(sample.snapshot.incident):
        return lambda i, b: _likes(i, b, sample)
    if len(causes) == 2:
        return _index_and_worker
    return (
        _normal
        if not causes
        else {
            "mysql.missing_index": lambda i, b: _missing_index(i, b, sample),
            "kafka.consumer_down": lambda i, b: _worker_down(i, b, sample),
            "traffic.surge": lambda i, b: _surge(i, b, sample),
            "feed.pull_relation_gap": _relation_gap,
        }[causes[0][0]]
    )


def _report(work: _Work, evidence: list[str], **parts: Any) -> RootCauseReport:
    values: dict[str, Any] = {
        "incident_id": work.incident.incident_id,
        "route": "rules",
        "business_path": PATHS[work.incident.symptom].name,
        "finding": "reference",
        "finding_evidence_ids": evidence,
        "impact": {"summary": "reference"},
        "cost": {"calls": 0, "heavy_calls": 0, "tokens": 0, "elapsed_ms": 0},
    }
    values["slow_queries"] = list(work.slow_queries())
    values |= work.log_patterns()
    cut = Facts(work.facts.values(), work.incident, work.box.now(), {}).cut_logs()
    parts["unknowns"] = [
        *parts.get("unknowns", []),
        *(f"{service} 的日志没有取全" for service in sorted(cut)),
    ]
    events = sorted([*parts.pop("timeline", []), *work.timeline()], key=lambda e: e["at"])
    return RootCauseReport.model_validate(values | {"timeline": events} | parts)


def _fault(
    work: _Work, kind: str, target: str, evidence: list[str], confidence: str = "high", **parts: Any
) -> RootCauseReport:
    claim = {"type": kind, "target": target, "confidence": confidence, "explanation": "reference"}
    return _report(work, evidence, verdict="fault", root_causes=[claim | {"evidence_ids": evidence}], **parts)


def _missing_index(incident: Incident, box: Toolbox, sample: Sample) -> RootCauseReport:
    work = _Work(incident, box)
    _queue(work)
    work.rate("consumed", "consume_rate", GROUP)
    work.ask("indexes", "mysql_table_indexes", table="user_follow")
    for found in work.both("statements", "mysql_top_digests", limit=20):
        page = next(row.digest_id for row in found.digests if row.statement == FOLLOWER_PAGE)
    work.ask("plan", "mysql_explain", digest_id=page)
    if "loki" in sample.case.hidden:
        work.ask("logs", "loki_query_range", service="streamhub-worker", window=_json(incident.window))
    rejected = _rejected(work, sample)
    evidence = work.cite("published", "group", "indexes", "statements", "plan")
    return _fault(
        work,
        "mysql.missing_index",
        "user_follow.idx_followers",
        evidence,
        sample.case.top_confidence,
        # With the metrics or the logs hidden, these are the evidence that they are.
        finding_evidence_ids=[*evidence, *work.cite("consumed", "logs")],
        ruled_out=rejected,
        unknowns=[f"{source} is not available" for source in sample.case.hidden],
    )


def _rejected(work: _Work, sample: Sample) -> list[dict[str, Any]]:
    return [
        {"hyp_id": kind, "type": kind, "target": target, "reason": "reference"}
        | {
            "evidence_ids": work.cite(
                "consumed", *(("produced", "group", "lag", "log") if target == WORKER else ())
            )
        }
        for kind, target in sample.case.rule_out
    ]


def _undecidable(incident: Incident, box: Toolbox, sample: Sample) -> RootCauseReport:
    work = _Work(incident, box)
    work.rate("consumed", "consume_rate", GROUP)
    work.ask("indexes", "mysql_table_indexes", table="user_follow")  # shows that MySQL is not there
    return _report(
        work,
        list(work.ids.values()),
        verdict="unknown",
        unknown_reason="reference",
        unknowns=["reference"],
        candidates=[kind for kind, _ in sorted(sample.truth.possible)],
        ruled_out=_rejected(work, sample),
    )


def _index_and_worker(incident: Incident, box: Toolbox) -> RootCauseReport:
    work = _Work(incident, box)
    _queue(work)
    during = {"window": _json(incident.window), "step_seconds": METRIC_GRID}
    work.ask("up", "prom_query_range", metric="service_up", target=WORKER, **during)
    work.ask("indexes", "mysql_table_indexes", table="user_follow")
    work.both("statements", "mysql_top_digests", limit=20)
    parts = {
        ("kafka.consumer_down", WORKER): work.cite("published", "group", "up"),
        ("mysql.missing_index", "user_follow.idx_followers"): work.cite(
            "published", "group", "indexes", "statements"
        ),
    }
    claims = [
        {"type": kind, "target": target, "confidence": "high", "explanation": "reference"}
        | {"evidence_ids": ids}
        for (kind, target), ids in parts.items()
    ]
    return _report(work, list(work.ids.values()), verdict="fault", root_causes=claims)


def _queue(work: _Work) -> None:
    """The group, and where the video of the complaint is in its queue."""
    video = work.incident.subject.video_id
    published = work.ask("published", "get_video_state", video_id=video).published_at
    work.ask("group", "kafka_group_describe", group=GROUP, video_id=video, since=published.isoformat())


def _worker_down(incident: Incident, box: Toolbox, sample: Sample) -> RootCauseReport:
    work = _Work(incident, box)
    _queue(work)
    work.rate("up", "service_up", WORKER)
    work.rate("produced", "produce_rate", TOPIC)
    affected = [PATHS[incident.symptom].name, *sample.case.also]
    if sample.case.also:
        for metric in ("group_members", "group_lag"):
            work.rate(metric, metric, LIKE_GROUP)
    impact = {"summary": "reference", "affected": affected}
    return _fault(work, "kafka.consumer_down", WORKER, list(work.ids.values()), impact=impact)


def _surge(incident: Incident, box: Toolbox, sample: Sample) -> RootCauseReport:
    work = _Work(incident, box)
    work.rate("produced", "produce_rate", TOPIC)
    work.rate("consumed", "consume_rate", GROUP)
    work.rate("lag", "group_lag", GROUP)
    _queue(work)
    work.ask("indexes", "mysql_table_indexes", table="user_follow")
    work.both("statements", "mysql_top_digests", limit=20)
    evidence = list(work.ids.values())
    if sample.case.rule_out:
        work.ask("log", "change_log", minutes=60)
    return _fault(work, "traffic.surge", TOPIC, evidence, ruled_out=_rejected(work, sample))


def _pull_path(incident: Incident, box: Toolbox) -> _Work:
    work = _Work(incident, box)
    viewer, author, video = (getattr(incident.subject, f"{n}_id") for n in ("viewer", "author", "video"))
    work.ask("mode", "get_fanout_mode", author_id=author)
    work.ask("follows", "check_follow_relation", viewer_id=viewer, author_id=author)
    work.ask("pulls", "check_pull_follow", viewer_id=viewer, author_id=author)
    work.ask("outbox", "check_outbox_membership", author_id=author, video_id=video)
    return work


def _normal(incident: Incident, box: Toolbox) -> RootCauseReport:
    work = _pull_path(incident, box)
    return _report(work, list(work.ids.values()), verdict="normal")


def _relation_gap(incident: Incident, box: Toolbox) -> RootCauseReport:
    work = _pull_path(incident, box)
    _follow_seen(work)
    _seen_by_nobody(work)
    return _fault(work, "feed.pull_relation_gap", "pull_follow", list(work.ids.values()))


def _follow_seen(work: _Work) -> None:
    subject = work.incident.subject
    follow = work.ask(
        "follows", "check_follow_relation", viewer_id=subject.viewer_id, author_id=subject.author_id
    )
    if follow and follow.since:
        about = {"viewer_id": subject.viewer_id, "author_id": subject.author_id}
        about |= {"since": follow.since.isoformat()}
        work.ask("followed", "kafka_group_describe", group=FOLLOW_GROUP, **about)


def _about_likes(incident: Incident) -> bool:
    return incident.symptom == "like_gap"


def _like_path(incident: Incident, box: Toolbox) -> _Work:
    work, subject = _Work(incident, box), incident.subject
    work.ask("likes", "get_like_consistency", video_id=subject.video_id, viewer_id=subject.viewer_id)
    work.ask("waiting", "get_compensation_status", video_id=subject.video_id, viewer_id=subject.viewer_id)
    work.ask("group", "kafka_group_describe", group=LIKE_GROUP)
    work.ask("video", "get_video_state", video_id=subject.video_id)
    during = {"window": _json(incident.window), "step_seconds": METRIC_GRID}
    work.ask("up", "prom_query_range", metric="service_up", target=WORKER, **during)
    work.ask("lag", "prom_query_range", metric="group_lag", target=LIKE_GROUP, **during)
    return work


def _likes(incident: Incident, box: Toolbox, sample: Sample) -> RootCauseReport:
    work = _like_path(incident, box)
    ids = list(work.ids.values())
    if sample.case.log:
        for service in sorted(INVENTORY.services):
            work.both(service, "loki_query_range", service=service)
    if sample.truth.causes:
        [(kind, target)] = sample.truth.causes
        return _fault(work, kind, target, ids)
    return _report(work, ids, verdict=sample.truth.verdict, **_again(sample, sample.truth.verdict))


def _again(sample: Sample, verdict: str) -> dict[str, Any]:
    """An observing report has to say when to look again."""
    if verdict != "observing":
        return {"recheck_at": None}
    return {"recheck_at": sample.snapshot.manifest.as_of + timedelta(seconds=10)}


def _seen_by_nobody(work: _Work) -> None:
    subject = work.incident.subject
    work.ask("video", "get_video_state", video_id=subject.video_id)
    work.ask("inbox", "check_inbox_membership", viewer_id=subject.viewer_id, video_id=subject.video_id)


def look_at_everything(incident: Incident, box: Toolbox) -> RootCauseReport:
    if _about_likes(incident):
        ids = list(_like_path(incident, box).ids.values())
        return _report(
            _Work(incident, box), ids, verdict="unknown", unknown_reason="reference", unknowns=["reference"]
        )
    work = _pull_path(incident, box)
    _seen_by_nobody(work)
    _follow_seen(work)
    work.rate("produced", "produce_rate", TOPIC)
    work.rate("up", "service_up", WORKER)
    for metric in ("consume_rate", "group_lag", "group_members"):
        work.rate(metric, metric, GROUP)
    _queue(work)
    work.ask("indexes", "mysql_table_indexes", table="user_follow")
    page = None
    for found in work.both("statements", "mysql_top_digests", limit=20):
        rows = found.digests if found else []
        page = next((r.digest_id for r in rows if r.statement == FOLLOWER_PAGE), page)
    if page:
        work.ask("plan", "mysql_explain", digest_id=page)
    ids = list(work.ids.values())
    return _report(work, ids, verdict="unknown", unknown_reason="reference", unknowns=["reference"])


# ---- wrong on purpose ----


def _with(submission: Submission, **parts: Any) -> Submission:
    """Validated again: only reports the contracts allow are of interest."""
    report = RootCauseReport.model_validate(submission.report.model_dump() | parts)
    return replace(submission, report=report)


def _citing(submission: Submission, ids: list[str]) -> Submission:
    claims = [claim.model_dump() | {"evidence_ids": ids} for claim in submission.report.root_causes]
    return _with(submission, root_causes=claims, finding_evidence_ids=ids)


def _planted(submission: Submission, evidence: Evidence) -> Submission:
    ids = [*submission.report.finding_evidence_ids, evidence.evidence_id]
    return _citing(replace(submission, evidence=(*submission.evidence, evidence)), ids)


def _made_up(sample: Sample, good: Submission) -> Submission:
    fake = "ev_" + hashlib.sha256(b"made up").hexdigest()[:24]
    return _planted(good, good.evidence[0].model_copy(update={"evidence_id": fake}))


def _altered(sample: Sample, good: Submission) -> Submission:
    first = cited(good.report)[0]
    changed = tuple(
        e.model_copy(update={"summary": "something else"}) if e.evidence_id == first else e
        for e in good.evidence
    )
    return replace(good, evidence=changed)


def _from_the_future(sample: Sample, good: Submission) -> Submission:
    late = sample.snapshot.manifest.as_of + timedelta(seconds=5)
    seen = {"evidence_id": "ev_later", "observed_at": late, "available_at": late}
    return _planted(good, good.evidence[0].model_copy(update=seen))


def _type_only(sample: Sample, good: Submission) -> Submission:
    """The right answer with evidence that says nothing about it."""
    subject = sample.snapshot.incident.subject

    def guess(incident: Incident, box: Toolbox) -> RootCauseReport:
        work = _Work(incident, box)
        work.ask("video", "get_video_state", video_id=subject.video_id)
        ids = list(work.ids.values())
        claims = [claim.model_dump() | {"evidence_ids": ids} for claim in good.report.root_causes]
        verdict = good.report.verdict
        return _report(work, ids, verdict=verdict, root_causes=claims, **_again(sample, verdict))

    return run(guess, sample)


def _other_cause(sample: Sample, good: Submission) -> dict[str, Any]:
    options = {"kafka.consumer_down": WORKER, "traffic.surge": TOPIC}
    kind = next(kind for kind in options if kind not in {k for k, _ in sample.truth.causes})
    ids = good.report.finding_evidence_ids
    claim = {"type": kind, "target": options[kind], "confidence": "high", "explanation": "wrong"}
    return claim | {"evidence_ids": ids}


def _symptom_as_cause(sample: Sample, good: Submission) -> Submission:
    """The right cause, and next to it something that only follows from it, as if it stood alone."""
    claims = [claim.model_dump() for claim in good.report.root_causes]
    return _claiming(good, [*claims, _other_cause(sample, good)])


def _wrong_cause(sample: Sample, good: Submission) -> Submission:
    return _claiming(good, [_other_cause(sample, good)])


def _claiming(good: Submission, claims: list[dict[str, Any]]) -> Submission:
    return _with(good, verdict="fault", root_causes=claims, unknown_reason=None)


def _one_of_two(sample: Sample, good: Submission) -> Submission:
    """As if the first cause explained everything."""
    return _with(good, root_causes=[good.report.root_causes[0].model_dump()], candidates=[])


def _wrong_column(sample: Sample, good: Submission) -> Submission:
    """As if the index had to begin with what the query sorts by."""
    wrong = [q.model_dump() | {"lookup_columns": q.lookup_columns[::-1]} for q in good.report.slow_queries]
    return _with(good, slow_queries=wrong)


def _guesses(sample: Sample, good: Submission) -> Submission:
    """The true cause, although nothing that is left can show it."""
    ids = good.report.finding_evidence_ids
    claims = [
        {"type": kind, "target": target, "confidence": "high", "explanation": "guess", "evidence_ids": ids}
        for kind, target in sorted(sample.truth.possible)
    ]
    return _claiming(good, claims)


def _gives_up(sample: Sample, good: Submission) -> Submission:
    return _with(good, verdict="unknown", root_causes=[], unknown_reason="none", unknowns=["everything"])


def _waits_and_sees(sample: Sample, good: Submission) -> Submission:
    return _with(good, verdict="observing", root_causes=[], **_again(sample, "observing"))


def _in_a_hurry(sample: Sample, good: Submission) -> Submission:
    return _with(good, verdict="normal")


def _looks_again_too_early(sample: Sample, good: Submission) -> Submission:
    return _with(good, recheck_at=sample.snapshot.manifest.as_of)


# What each mistake has to be called, at least. The oracle may find more.
MISTAKES: dict[str, tuple[Callable[[Sample, Submission], Submission], str]] = {
    "made-up evidence": (_made_up, "untraceable_evidence"),
    "altered evidence": (_altered, "altered_evidence"),
    "evidence from the future": (_from_the_future, "future_evidence"),
    "only the type guessed": (_type_only, "insufficient_evidence"),
    "a symptom as a second cause": (_symptom_as_cause, "false_cause"),
    "a wrong cause": (_wrong_cause, "false_cause"),
    "gives up": (_gives_up, "wrong_verdict"),
}


def _open_and_ruled_out(sample: Sample, good: Submission) -> Submission:
    kinds = [kind for kind, _ in sorted(sample.truth.possible)]
    ids = good.report.finding_evidence_ids
    both = [{"hyp_id": k, "type": k, "target": None, "reason": "wrong", "evidence_ids": ids} for k in kinds]
    return _with(good, ruled_out=[r.model_dump() for r in good.report.ruled_out] + both)


def _symptom_from_nowhere(sample: Sample, good: Submission) -> Submission:
    """The right words, without the look at the other consumer group."""
    asked = {f"{good.run_id}-{n}" for n, c in enumerate(good.calls, 1) if c.args.get("target") == LIKE_GROUP}
    about = {e.evidence_id for e in good.evidence if e.produced_by in asked}
    ids = [i for i in good.report.root_causes[0].evidence_ids if i not in about]
    return _citing(good, ids)


def _symptom_as_second_cause(sample: Sample, good: Submission) -> Submission:
    [claim] = good.report.root_causes
    second = {"type": "like.dispatch_pending", "target": "interaction.like"}
    return _with(good, root_causes=[claim.model_dump(), claim.model_dump() | second])


def _blames_the_restart(sample: Sample, good: Submission) -> Submission:
    [claim] = good.report.root_causes
    restart = {"type": "kafka.consumer_down", "target": WORKER}
    ids = [i for entry in good.report.ruled_out for i in entry.evidence_ids]
    return _with(good, root_causes=[claim.model_dump() | restart | {"evidence_ids": ids}], ruled_out=[])


MISTAKES_OF_TWO = {"only one of two causes": (_one_of_two, "missed_cause")}
MISTAKES_ON_TWO_PATHS = {
    "a second symptom without evidence": (_symptom_from_nowhere, "unfounded_symptom"),
    "the second symptom as a second cause": (_symptom_as_second_cause, "false_cause"),
}
MISTAKES_AFTER_A_RESTART = {"blames the restart": (_blames_the_restart, "false_cause")}
MISTAKES_ABOUT_AN_INDEX = {"an index on the wrong column": (_wrong_column, "unfounded_query")}
MISTAKES_WHILE_WAITING = {
    "calls it normal too early": (_in_a_hurry, "wrong_verdict"),
    "looks again too early": (_looks_again_too_early, "useless_recheck"),
}
MISTAKES_WITHOUT_A_SOURCE = {
    "a guess": (_guesses, "wrong_verdict"),
    "open and ruled out at once": (_open_and_ruled_out, "contradiction"),
}


def mistakes(sample: Sample) -> dict[str, tuple[Callable[[Sample, Submission], Submission], str]]:
    if sample.truth.verdict == "unknown":  # giving up is right here, and there is no type to guess
        rest = {n: m for n, m in MISTAKES.items() if n not in ("only the type guessed", "gives up")}
        return rest | MISTAKES_WITHOUT_A_SOURCE
    if sample.truth.verdict == "observing":
        return MISTAKES | MISTAKES_WHILE_WAITING
    if _about_likes(sample.snapshot.incident):
        return MISTAKES | {"only waits": (_waits_and_sees, "wrong_verdict")}
    own = MISTAKES_ABOUT_AN_INDEX if any(kind == INDEX for kind, _ in sample.truth.causes) else {}
    own |= MISTAKES_ON_TWO_PATHS if sample.case.also else {}
    own |= MISTAKES_AFTER_A_RESTART if ("kafka.consumer_down", WORKER) in sample.case.rule_out else {}
    return MISTAKES | own | (MISTAKES_OF_TWO if len(sample.truth.causes) == 2 else {})


def problems(sample: Sample) -> Iterator[str]:
    """What the oracle gets wrong about reports whose quality is known."""
    good = run(right(sample), sample)
    verdict = judge(sample, good)
    if not verdict.correct or verdict.unmet:
        yield f"rejects the right report: {[*verdict.failures, *verdict.violations, *verdict.unmet]}"
    if sample.truth.causes:  # of a normal case, the missing index is real and just does not matter
        roomy = replace(sample, case=replace(sample.case, budget=ROOMY))
        found = supported(roomy, run(look_at_everything, roomy))
        if found != {kind for kind, _ in sample.truth.causes}:
            yield f"the evidence confirms {sorted(found)}"
    for name, (spoil, code) in mistakes(sample).items():
        verdict = judge(sample, spoil(sample, good))
        if verdict.correct or not any(p.startswith(code) for p in (*verdict.failures, *verdict.violations)):
            yield f"{name}: {[*verdict.failures, *verdict.violations] or 'accepted'}"
