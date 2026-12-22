import json
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError

from rootcause.contracts import schemas
from rootcause.contracts.base import ErrorCode, TimeWindow, ToolError, ToolResult
from rootcause.contracts.diagnosis import EscalationReason, Hypothesis, RootCauseClaim, RootCauseReport
from rootcause.contracts.evidence import Evidence, evidence_id
from rootcause.contracts.incident import Incident, IncidentRequest, Scope, Subject

T0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
WINDOW = {"start": T0, "end": T0 + timedelta(minutes=10)}
BASELINE = {"start": T0 - timedelta(minutes=30), "end": T0}

# "I follow this author but their new video is missing from my feed."
REQUEST: dict[str, Any] = {
    "entry": "complaint",
    "symptom": "feed_missing",
    "observed_at": "2026-12-22T10:02:00Z",
    "subject": {"viewer_id": "101", "author_id": "202", "video_id": "303"},
    "context": {"refresh": True, "cursor": None, "page_size": 10},
    "question": "关注页刷新后看不到刚发布的视频",
}
INCIDENT = REQUEST | {
    "incident_id": "inc-1",
    "window": WINDOW,
    "baseline": BASELINE,
    "services": ["streamhub-api", "streamhub-worker"],
    "scope_ref": "scope-1",
}
EVIDENCE: dict[str, Any] = {
    "evidence_id": "ev_1",
    "observed_at": T0,
    "available_at": T0,
    "complete": True,
    "source_id": "kafka",
    "kind": "consumer_state",
    "subject": "streamhub-feed-fanout",
    "window": WINDOW,
    "summary": "消费组成员数为 0",
    "values": {"members": 0},
    "anomalous": True,
    "produced_by": "call-1",
}
ESCALATION = {"kind": "rule_refuted", "evidence_ids": ["ev_1"], "note": "消费速率低于基线"}
CLAIM = {
    "type": "mysql.missing_index",
    "target": "idx_followers",
    "confidence": "high",
    "evidence_ids": ["ev_1"],
    "explanation": "查粉丝的 SQL 全表扫描",
}
FAULT: dict[str, Any] = {
    "incident_id": "inc-1",
    "verdict": "fault",
    "route": "rules",
    "business_path": "B1",
    "finding": "扇出变慢",
    "finding_evidence_ids": ["ev_1"],
    "root_causes": [CLAIM],
    "impact": {"summary": "收件箱延迟"},
    "cost": {"calls": 5, "heavy_calls": 1, "tokens": 0, "elapsed_ms": 900},
}
NORMAL = FAULT | {"verdict": "normal", "root_causes": []}


def rejects(model: Any, data: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        model.model_validate(data)


# ---- time ----


def test_times_are_normalized_to_utc() -> None:
    beijing = timezone(timedelta(hours=8))
    window = TimeWindow(start=T0.astimezone(beijing), end=T0 + timedelta(hours=2))
    assert window.start == T0
    assert window.start.tzinfo is UTC


@pytest.mark.parametrize(
    ("start", "end", "message"),
    [
        (T0.replace(tzinfo=None), T0, "timezone"),
        ("0001-01-01T00:00:00+01:00", T0, "out of range"),
        (T0, "9999-12-31T23:59:59-01:00", "out of range"),
        (T0, T0, "after its start"),
        (T0, T0 - timedelta(seconds=1), "after its start"),
        (T0, T0 + timedelta(hours=2, seconds=1), "2 hours"),
    ],
)
def test_illegal_windows(start: object, end: object, message: str) -> None:
    rejects(TimeWindow, {"start": start, "end": end}, message)


# ---- request, scope, incident ----


def test_a_complete_complaint_misses_nothing() -> None:
    assert IncidentRequest.model_validate(REQUEST).missing_fields() == []


def test_missing_subject_fields_are_listed_not_guessed() -> None:
    feed = IncidentRequest.model_validate(REQUEST | {"subject": {"viewer_id": "101"}})
    assert feed.missing_fields() == ["subject.author_id", "subject.video_id"]
    like = IncidentRequest.model_validate(REQUEST | {"symptom": "like_gap", "subject": {}})
    assert like.missing_fields() == ["subject.video_id"]
    alert = {"entry": "alert", "symptom": "component_alert", "observed_at": T0}
    assert IncidentRequest.model_validate(alert).missing_fields() == []


@pytest.mark.parametrize("bad", ["0", "-1", "01", "abc", "1 OR 1=1", "", "٣", "9223372036854775808", 101])
def test_illegal_ids(bad: object) -> None:
    rejects(Subject, {"viewer_id": bad}, "viewer_id")


def test_largest_snowflake_id_is_accepted() -> None:
    assert Subject(viewer_id="9223372036854775807").viewer_id == "9223372036854775807"


def test_scope_denies_objects_outside_the_grant() -> None:
    scope = Scope(scope_ref="s", environment="lab", viewer_ids={"101"}, author_ids={"202"})
    assert scope.denied_fields(Subject(viewer_id="101", author_id="202")) == []
    assert scope.denied_fields(Subject(viewer_id="102", video_id="303")) == [
        "subject.viewer_id",
        "subject.video_id",
    ]


def test_scope_covers_every_subject_field() -> None:
    everything = Subject(viewer_id="1", author_id="2", video_id="3", request_id="r")
    nothing = Scope(scope_ref="s", environment="lab")
    assert nothing.denied_fields(everything) == [f"subject.{name}" for name in Subject.model_fields]
    granted = Scope(scope_ref="s", environment="lab", request_ids={"r"})
    assert granted.denied_fields(Subject(request_id="r")) == []


def test_scope_exists_only_for_the_lab() -> None:
    rejects(Scope, {"scope_ref": "s", "environment": "production"}, "environment")


def test_valid_incident() -> None:
    assert Incident.model_validate(INCIDENT).snapshot_id is None


@pytest.mark.parametrize("field", ["incident_id", "window", "baseline", "scope_ref", "observed_at"])
def test_incident_required_fields(field: str) -> None:
    rejects(Incident, {k: v for k, v in INCIDENT.items() if k != field}, "Field required")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"services": ["mysql-prod"]}, "unknown service"),
        ({"baseline": WINDOW}, "baseline must end"),
        ({"entry": "alert", "alerts": []}, "at least one alert"),
        ({"root_cause": "leaked"}, "Extra inputs"),
    ],
)
def test_illegal_incidents(change: dict[str, Any], message: str) -> None:
    rejects(Incident, INCIDENT | change, message)


# ---- tools and evidence ----


def test_every_error_code_has_one_retry_policy() -> None:
    retryable = {code for code in ErrorCode if ToolError.of(code, "x").retryable}
    assert retryable == {ErrorCode.TIMEOUT, ErrorCode.LLM_INVALID_OUTPUT}
    rejects(ToolError, {"code": "E_SCOPE_DENIED", "message": "x", "retryable": True}, "retryable must be")


def test_tool_result_is_either_data_or_error() -> None:
    base = {"source": "replay", "cost_class": "cheap", "elapsed_ms": 1}
    error = ToolError.of(ErrorCode.NOT_IN_SNAPSHOT, "没有观察记录")
    assert ToolResult[int].model_validate(base | {"ok": True, "data": 0}).data == 0
    assert ToolResult[int].model_validate(base | {"ok": False, "error": error}).data is None
    schema = Draft202012Validator(json.loads(schemas.render()["ToolResult.json"]))
    assert schema.is_valid(base | {"ok": True, "data": 0})
    assert schema.is_valid(base | {"ok": False, "error": error.model_dump(mode="json")})
    for broken in (
        {"ok": True},
        {"ok": True, "data": None},
        {"ok": True, "data": 0, "error": error},
        {"ok": False},
        {"ok": False, "data": 0, "error": error},
    ):
        rejects(ToolResult[int], base | broken, "result carries")
        as_json = {k: v.model_dump(mode="json") if v is error else v for k, v in broken.items()}
        assert not schema.is_valid(base | as_json), broken


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"available_at": T0 - timedelta(seconds=1)}, "before it was observed"),
        ({"kind": "source_unavailable"}, "gap, not an anomaly"),
        ({"values": {"ratio": float("nan")}}, "finite"),
        ({"summary": "  "}, "summary"),
    ],
)
def test_illegal_evidence(change: dict[str, Any], message: str) -> None:
    Evidence.model_validate(EVIDENCE)
    rejects(Evidence, EVIDENCE | change, message)


def test_evidence_id_depends_on_content_and_not_on_key_order() -> None:
    base: dict[str, Any] = {
        "run_id": "r",
        "snapshot_id": "s",
        "tool": "t",
        "args": {"a": 1, "b": 2},
        "observed_at": T0,
        "fields": {"x": 1},
    }
    same = evidence_id(**base)
    assert evidence_id(**base | {"args": {"b": 2, "a": 1}}) == same
    assert evidence_id(**base | {"observed_at": T0.astimezone(timezone(timedelta(hours=8)))}) == same
    changes: list[dict[str, Any]] = [
        {"run_id": "r2"},
        {"snapshot_id": None},
        {"tool": "t2"},
        {"args": {"a": 1}},
        {"observed_at": T0 + timedelta(milliseconds=1)},
        {"fields": {"x": 2}},
    ]
    assert len({same, *(evidence_id(**base | change) for change in changes)}) == len(changes) + 1


# ---- hypotheses and escalation ----


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"status": "confirmed", "target": "idx_followers"}, "supporting evidence"),
        ({"status": "refuted"}, "refuting evidence"),
        ({"status": "confirmed", "supporting": ["ev_1"]}, "needs a target"),
        ({"status": "confirmed", "supporting": ["ev_1"], "target": "idx_followers"}, "canonical target"),
        (
            {"type": "redis.hot_key", "status": "confirmed", "supporting": ["ev_1"], "target": "rank:hot"},
            "not enabled",
        ),
        ({"origin": "retrieval"}, "source_case_ids"),
        ({"score": 1.1}, "score"),
    ],
)
def test_illegal_hypotheses(change: dict[str, Any], message: str) -> None:
    base = {"hyp_id": "h1", "type": "mysql.missing_index", "origin": "replan"}
    Hypothesis.model_validate(base)
    rejects(Hypothesis, base | change, message)


def test_optional_causes_may_compete_but_not_be_confirmed() -> None:
    assert Hypothesis(hyp_id="h2", type="redis.hot_key", origin="replan").status == "open"


@pytest.mark.parametrize("kind", ["multi_anomaly", "missing_data", "change_interference", "rule_refuted"])
def test_escalation_needs_its_trigger(kind: str) -> None:
    sources = {"missing_sources": ["loki"]} if kind == "missing_data" else {}
    EscalationReason.model_validate(ESCALATION | {"kind": kind} | sources)
    rejects(EscalationReason, {"kind": kind, "note": "x"} | sources, "evidence that triggered it")


def test_escalation_specific_fields() -> None:
    rejects(EscalationReason, ESCALATION | {"kind": "missing_data"}, "missing_sources")
    rejects(EscalationReason, {"kind": "budget_insufficient", "note": "x"}, "budget_left")
    EscalationReason.model_validate({"kind": "no_rule", "note": "没有规则覆盖该症状组合"})
    budget = {"calls": 8, "heavy_calls": 1, "tokens": 0, "wall_ms": 1}
    EscalationReason.model_validate({"kind": "budget_insufficient", "note": "x", "budget_left": budget})


# ---- report ----


@pytest.mark.parametrize(
    "data",
    [
        FAULT,
        NORMAL,
        NORMAL | {"verdict": "observing", "recheck_at": T0},
        NORMAL
        | {
            "verdict": "unknown",
            "finding_evidence_ids": [],
            "unknown_reason": "日志不可用",
            "unknowns": ["补偿状态"],
        },
        FAULT | {"route": "model", "escalation_reasons": [ESCALATION]},
    ],
)
def test_legal_reports_survive_a_json_round_trip(data: dict[str, Any]) -> None:
    report = RootCauseReport.model_validate(data)
    assert RootCauseReport.model_validate_json(report.model_dump_json()) == report


def test_claims_are_stored_under_their_canonical_target() -> None:
    assert RootCauseReport.model_validate(FAULT).root_causes[0].target == "user_follow.idx_followers"


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (FAULT | {"root_causes": []}, "required for a fault"),
        (NORMAL | {"root_causes": [CLAIM]}, "forbidden otherwise"),
        (FAULT | {"root_causes": [CLAIM | {"evidence_ids": []}]}, "at least 1 item"),
        (FAULT | {"root_causes": [CLAIM | {"target": "user_stat"}]}, "not a registered target"),
        (FAULT | {"root_causes": [CLAIM | {"target": b"user_stat"}]}, "not a registered target"),
        (FAULT | {"root_causes": [CLAIM | {"type": "kafka.consumer_slow"}]}, "not enabled"),
        # Two spellings of one cause are still one cause.
        (FAULT | {"root_causes": [CLAIM, CLAIM | {"target": "user_follow.idx_followers"}]}, "twice"),
        (FAULT | {"finding_evidence_ids": []}, "needs evidence"),
        (NORMAL | {"finding_evidence_ids": []}, "needs evidence"),
        (NORMAL | {"verdict": "observing"}, "recheck_at"),
        (NORMAL | {"verdict": "unknown"}, "reason and the missing facts"),
        (FAULT | {"route": "model"}, "escalation reasons"),
        (FAULT | {"escalation_reasons": [ESCALATION]}, "escalation reasons"),
        (FAULT | {"cost": {"calls": 1, "heavy_calls": 2, "tokens": 0, "elapsed_ms": 1}}, "heavy calls"),
    ],
)
def test_illegal_reports(data: dict[str, Any], message: str) -> None:
    rejects(RootCauseReport, data, message)


def test_a_claim_changed_after_validation_is_caught_by_the_report() -> None:
    claim = RootCauseClaim.model_validate(CLAIM)
    claim.evidence_ids.clear()
    rejects(RootCauseReport, FAULT | {"root_causes": [claim]}, "at least 1 item")
    moved = RootCauseClaim.model_validate(CLAIM).model_copy(update={"target": "user_stat"})
    rejects(RootCauseReport, FAULT | {"root_causes": [moved]}, "not a registered target")


def test_remediation_always_needs_a_person() -> None:
    action = {"action_id": "mysql.add_index", "risk": "medium", "rationale": "x"}
    report = RootCauseReport.model_validate(FAULT | {"remediation": [action]})
    assert report.remediation[0].requires_approval is True
    rejects(RootCauseReport, FAULT | {"remediation": [action | {"requires_approval": False}]}, "True")


# ---- schemas ----


def test_exported_schemas_are_current() -> None:
    required = {
        "IncidentRequest",
        "Incident",
        "Evidence",
        "EscalationReason",
        "RootCauseReport",
        "ToolResult",
    }
    assert required <= set(schemas.EXPORTED)
    on_disk = {path.name: path.read_text(encoding="utf-8") for path in schemas.SCHEMA_DIR.glob("*.json")}
    assert on_disk == schemas.render(), "run: python -m rootcause.contracts.schemas"
