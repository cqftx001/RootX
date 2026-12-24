"""Hypotheses, the reasons a case leaves the rules, and the final report."""

from typing import Literal, Self

from pydantic import Field, ValidationInfo, field_validator, model_validator

from rootcause.contracts.base import Budget, ContractModel, Text, TimeWindow, UtcDatetime
from rootcause.resources import INVENTORY

# Closed set. Only the types registered in streamhub.toml can be confirmed; the rest may still be proposed
# as competing explanations.
RootCauseType = Literal[
    "mysql.missing_index",
    "mysql.lock_wait",
    "mysql.slow_query_other",
    "db_pool.misconfigured",
    "network.db_latency",
    "redis.hot_key",
    "redis.node_stall",
    "kafka.consumer_down",
    "kafka.consumer_slow",
    "traffic.surge",
    "transcoder.cpu_limited",
    "transcoder.down",
    "storage.latency",
    "downstream.timeout",
    "jvm.heap_pressure",
    "none.planned_load",
    "feed.pull_relation_gap",
    "like.dispatch_pending",
    "recommend.snapshot_fallback",
    "cache.detail_miss",
]


class Hypothesis(ContractModel):
    hyp_id: Text
    type: RootCauseType
    target: Text | None = None  # unknown until located
    status: Literal["open", "supported", "refuted", "confirmed", "inconclusive"] = "open"
    score: float = Field(default=0, ge=0, le=1)  # ordering only, not a probability
    supporting: list[Text] = []
    refuting: list[Text] = []
    origin: Literal["triage", "replan", "skill_finding", "retrieval"]
    source_case_ids: list[Text] = []
    note: str = ""

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.status in ("supported", "confirmed") and not self.supporting:
            raise ValueError(f"a {self.status} hypothesis needs supporting evidence")
        if self.status == "refuted" and not self.refuting:
            raise ValueError("a refuted hypothesis needs refuting evidence")
        if self.status == "confirmed":
            if self.target is None:
                raise ValueError("a confirmed hypothesis needs a target")
            if (canonical := INVENTORY.canonical_target(self.type, self.target)) != self.target:
                raise ValueError(f"use the canonical target {canonical!r}")
        if (self.origin == "retrieval") != bool(self.source_case_ids):
            raise ValueError("source_case_ids belong to hypotheses that came from retrieval")
        return self


class EscalationReason(ContractModel):
    """Why the rules could not finish, handed on together with what they already found."""

    kind: Literal[
        "multi_anomaly",
        "missing_data",
        "change_interference",
        "rule_refuted",
        "budget_insufficient",
        "no_rule",
    ]
    candidates: list[Text] = []
    evidence_ids: list[Text] = []
    missing_sources: list[Text] = []
    budget_left: Budget | None = None
    note: Text

    @model_validator(mode="after")
    def _check(self) -> Self:
        # The budget is checked before any rule runs, and "no rule matches" is decided from the symptoms
        # alone. Every other reason is a judgement about something a tool returned.
        if self.kind not in ("budget_insufficient", "no_rule") and not self.evidence_ids:
            raise ValueError(f"{self.kind} needs the evidence that triggered it")
        if self.kind == "budget_insufficient" and self.budget_left is None:
            raise ValueError("budget_insufficient needs budget_left")
        if self.kind == "missing_data" and not self.missing_sources:
            raise ValueError("missing_data needs missing_sources")
        return self


class RootCauseClaim(ContractModel):
    type: RootCauseType
    target: Text
    confidence: Literal["high", "medium", "low"]
    evidence_ids: list[Text] = Field(min_length=1)
    explanation: Text

    @field_validator("target")
    @classmethod
    def _canonicalize(cls, target: str, info: ValidationInfo) -> str:
        if "type" not in info.data:  # the type itself was rejected
            return target
        return INVENTORY.canonical_target(info.data["type"], target)


class RuledOut(ContractModel):
    hyp_id: Text
    type: RootCauseType
    target: Text | None = None
    reason: Text
    evidence_ids: list[Text] = Field(min_length=1)


BusinessState = Literal[
    "published",
    "followed",
    "undelivered",
    "pull_entry_missing",
    "like_unconfirmed",  # written down to be sent again, because Kafka did not confirm it
    "like_unstored",
]


class TimelineEvent(ContractModel):
    """``at`` is exact, unless a metric showed it. Then it is the first sample that did, and the event itself
    lies between ``after`` and ``at``, or with ``open_start`` nobody knows how long before."""

    kind: Literal["business", "anomaly", "change"]
    at: UtcDatetime
    after: UtcDatetime | None = None
    until: UtcDatetime | None = None  # the last sample of an anomaly that was not there to the end
    open_start: bool = False
    metric: Text | None = None  # that shows the anomaly
    state: BusinessState | None = None  # what a business event is about, for a machine
    subject: Text
    description: Text  # of a change: "<kind>：<summary>", as it was logged
    # Only of a change, to the first anomaly. "after" is no cause of that one, "before" is no proof. None if
    # nothing was wrong.
    relation: Literal["before", "after", "unclear"] | None = None
    evidence_ids: list[Text] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.after and (self.after >= self.at or self.open_start):
            raise ValueError("after has to lie before at, and excludes an open start")
        if self.until and self.until < self.at:
            raise ValueError("an anomaly cannot end before it was seen")
        anomaly = self.kind == "anomaly"
        if anomaly != bool(self.after or self.open_start) or anomaly != bool(self.metric):
            raise ValueError("an anomaly has a metric and begins after a known time or at an unknown one")
        if self.until and not anomaly:
            raise ValueError("only an anomaly lasts")
        if (self.kind == "business") != bool(self.state):
            raise ValueError("a business event, and nothing else, has a state")
        if self.relation and self.kind != "change":
            raise ValueError("only a change has a relation to the first anomaly")
        return self


class SlowQuery(ContractModel):
    """A statement that got much more expensive. Costs are averages of one execution, before and during."""

    digest_id: Text
    statement: Text  # as MySQL normalized it, without any values
    table: Text | None = None  # None: the statement is not simple enough to say
    lookup_columns: list[Text] = []  # an index made for it begins with these
    lacks_index: bool | None = None  # whether no index of the table begins like that. None: nobody looked
    executions: int = Field(ge=1)  # during the incident
    rows_before: float = Field(ge=0)
    rows_during: float = Field(ge=0)
    ms_before: float = Field(ge=0)
    ms_during: float = Field(ge=0)
    evidence_ids: list[Text] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.table is None and (self.lookup_columns or self.lacks_index is not None):
            raise ValueError("nothing is known about the index of an unknown table")
        if self.lacks_index and not self.lookup_columns:
            raise ValueError("a missing index needs its columns")
        return self


class LogPattern(ContractModel):
    """Warnings or errors that are alike once their values are masked, and that are new or many more than
    before. A hint for a person, never the reason for a conclusion."""

    service: Text
    level: Literal["WARN", "ERROR"]
    logger: Text
    pattern: Text
    exception: Text | None = None
    before: int = Field(ge=0)
    during: int = Field(ge=1)
    at_least: bool = False  # the lines of the incident are not all known
    first_at: UtcDatetime  # of the known ones
    evidence_ids: list[Text] = Field(min_length=1)


class Impact(ContractModel):
    summary: Text
    affected: list[Text] = []
    window: TimeWindow | None = None
    error_count: int | None = Field(default=None, ge=0)  # None means not measured, never 0


class RemediationSuggestion(ContractModel):
    action_id: Text
    params: dict[str, str] = {}
    risk: Literal["low", "medium", "high"]
    requires_approval: Literal[True] = True
    rationale: Text


class RunCost(ContractModel):
    calls: int = Field(ge=0)
    heavy_calls: int = Field(ge=0)
    tokens: int = Field(ge=0)
    elapsed_ms: int = Field(ge=0)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.heavy_calls > self.calls:
            raise ValueError("heavy calls are part of all calls")
        return self


class RootCauseReport(ContractModel):
    """Structural rules only. Checks that need the evidence store belong to ReportValidator (T3.7)."""

    incident_id: Text
    verdict: Literal["fault", "normal", "observing", "unknown"]
    route: Literal["rules", "search", "model"]  # who chose the checks at last
    escalation_reasons: list[EscalationReason] = []
    business_path: Text
    finding: Text
    finding_evidence_ids: list[Text] = []
    candidates: list[Text] = []
    recheck_at: UtcDatetime | None = None
    root_causes: list[RootCauseClaim] = []
    ruled_out: list[RuledOut] = []
    timeline: list[TimelineEvent] = []
    omitted_changes: int = Field(default=0, ge=0)  # known, and not in the timeline
    slow_queries: list[SlowQuery] = []  # whether or not they explain the complaint
    log_patterns: list[LogPattern] = []
    omitted_log_patterns: int = Field(default=0, ge=0)  # known, and not listed
    impact: Impact
    remediation: list[RemediationSuggestion] = []
    unknowns: list[Text] = []
    unknown_reason: Text | None = None
    related_cases: list[Text] = []
    cost: RunCost

    @field_validator("root_causes")
    @classmethod
    def _distinct(cls, claims: list[RootCauseClaim]) -> list[RootCauseClaim]:
        if len({(claim.type, claim.target) for claim in claims}) != len(claims):
            raise ValueError("the same root cause is reported twice")
        return claims

    @model_validator(mode="after")
    def _check(self) -> Self:
        if (self.verdict == "fault") != bool(self.root_causes):
            raise ValueError("root causes are required for a fault and forbidden otherwise")
        if self.verdict != "unknown" and not self.finding_evidence_ids:
            raise ValueError(f"a {self.verdict} verdict needs evidence for its finding")
        if [event.at for event in self.timeline] != sorted(event.at for event in self.timeline):
            raise ValueError("the timeline is not in order")
        if self.verdict == "observing" and self.recheck_at is None:
            raise ValueError("an observing verdict needs recheck_at")
        if self.verdict == "unknown" and not (self.unknown_reason and self.unknowns):
            raise ValueError("an unknown verdict needs a reason and the missing facts")
        if (self.route != "rules") != bool(self.escalation_reasons):
            raise ValueError("escalation reasons are required beyond the rules and forbidden otherwise")
        return self
