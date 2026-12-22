"""Facts produced by tools. A model never writes one."""

import hashlib
import json
from typing import Literal, Self

from pydantic import JsonValue, model_validator

from rootcause.contracts.base import ContractModel, Text, TimeWindow, UtcDatetime

EvidenceKind = Literal[
    "metric_shift",
    "metric_onset",
    "saturation",
    "slow_query",
    "explain_plan",
    "missing_index",
    "lock_wait",
    "node_skew",
    "hot_key",
    "consumer_state",
    "rate_compare",
    "log_pattern",
    "change_record",
    "resource_throttle",
    "client_server_gap",
    "source_unavailable",
    "feed_path",
    "follow_relation",
    "like_state",
    "compensation",
    "transcode_state",
    "recall_path",
    "cache_path",
    "business_impact",
    "skill_finding",
]


class Evidence(ContractModel):
    evidence_id: Text
    observed_at: UtcDatetime
    available_at: UtcDatetime  # when the agent could first have read it; replay compares it with as_of
    complete: bool
    source_id: Text
    kind: EvidenceKind
    subject: Text
    window: TimeWindow
    summary: Text  # written by code, never by a model
    values: dict[str, float | str]
    anomalous: bool
    produced_by: Text  # tool_call_id

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.available_at < self.observed_at:
            raise ValueError("evidence cannot be available before it was observed")
        if self.kind == "source_unavailable" and self.anomalous:
            raise ValueError("a missing source is a gap, not an anomaly")
        return self


def evidence_id(
    *,
    run_id: str,
    snapshot_id: str | None,
    tool: str,
    args: dict[str, JsonValue],
    observed_at: UtcDatetime,
    fields: dict[str, JsonValue],
) -> str:
    """Stable digest of where a fact came from and what it said. Equal inputs give equal ids."""
    if observed_at.tzinfo is None:
        raise ValueError("observed_at must be timezone-aware")
    payload = {
        "run_id": run_id,
        "snapshot_id": snapshot_id,
        "tool": tool,
        "args": args,
        "observed_at": observed_at.timestamp(),
        "fields": fields,
    }
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    return "ev_" + hashlib.sha256(canonical.encode()).hexdigest()[:24]
