"""The only way to call a tool: arguments, scope and budget are checked here, for every caller."""

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol

from pydantic import JsonValue, ValidationError

from rootcause.contracts.base import ContractModel, ErrorCode, TimeWindow, ToolError, ToolResult
from rootcause.contracts.evidence import Evidence, evidence_id
from rootcause.contracts.incident import Scope, Subject
from rootcause.tools.budget import BudgetMeter, CostClass
from rootcause.tools.errors import ToolFailure
from rootcause.tools.models import UNKNOWN_TARGET
from rootcause.tools.registry import TOOLS, ToolSpec

audit = logging.getLogger("rootcause.audit")

# After these the source itself is the gap, and the report has to say so.
_SOURCE_GAPS = frozenset(
    {
        ErrorCode.TIMEOUT,
        ErrorCode.SOURCE_UNAVAILABLE,
        ErrorCode.NOT_IN_SNAPSHOT,
        ErrorCode.STALE_DATA,
    }
)


@dataclass(frozen=True)
class Observation:
    data: ContractModel
    observed_at: datetime
    available_at: datetime
    complete: bool = True


class Backend(Protocol):
    source: Literal["live", "replay"]
    snapshot_id: str | None

    def now(self) -> datetime:
        """The present of this backend. In a replay that is the cutoff."""
        ...

    def run(self, tool: str, args: Any, timeout: float) -> Observation:
        """Answers one validated call within ``timeout`` seconds, or raises ToolFailure."""
        ...


class Toolbox:
    def __init__(
        self,
        *,
        run_id: str,
        scope: Scope,
        window: TimeWindow,
        baseline: TimeWindow,
        budget: BudgetMeter,
        backend: Backend,
    ) -> None:
        self.budget = budget
        self.evidence: dict[str, Evidence] = {}
        self._run_id = run_id
        self._scope = scope
        self._window = window
        self._windows = (window, baseline)
        self._backend = backend
        self._calls = 0

    def now(self) -> datetime:
        """The present as the source has it. In a replay that is the cutoff."""
        return self._backend.now()

    def call(self, tool: str, args: dict[str, JsonValue]) -> ToolResult[Any]:
        started = time.monotonic()
        self._calls += 1
        call_id = f"{self._run_id}-{self._calls}"
        spec = TOOLS.get(tool)
        if spec is None:
            # Unknown names are not repeated: they can carry anything.
            return self._fail(ErrorCode.QUERY_REJECTED, "unknown tool", "cheap", started, call_id, "unknown")

        def fail(code: ErrorCode, message: str, evidence_ids: list[str] | None = None) -> ToolResult[Any]:
            return self._fail(code, message, spec.cost, started, call_id, tool, evidence_ids)

        try:
            parsed = spec.args.model_validate(args)
        except ValidationError as error:
            # The offending input is left out: it may be a prompt injection or someone else's id.
            problems = error.errors(include_url=False, include_input=False, include_context=False)
            unknown = any(problem["type"] == UNKNOWN_TARGET for problem in problems)
            names = {str(p["loc"][0]) if p["loc"] else "arguments" for p in problems}
            known = names & {*spec.args.model_fields, "arguments"}
            fields = ", ".join(sorted(known | ({"an unknown field"} if names - known else set())))
            code = ErrorCode.UNKNOWN_TARGET if unknown else ErrorCode.QUERY_REJECTED
            return fail(code, f"invalid arguments: {fields}")

        named = {name: value for name, value in dict(parsed).items() if name in Subject.model_fields}
        if denied := self._scope.denied_fields(Subject(**named)):
            return fail(ErrorCode.SCOPE_DENIED, f"outside the incident scope: {', '.join(denied)}")

        requested = getattr(parsed, "window", None)
        if requested and not any(
            w.start <= requested.start and requested.end <= w.end for w in self._windows
        ):
            return fail(ErrorCode.SCOPE_DENIED, "outside the incident window and its baseline")

        failure: ToolFailure | None = None
        for _ in range(2):  # one retry, for timeouts only
            if exhausted := self.budget.reserve(spec.cost):
                if failure is None:
                    return fail(ErrorCode.BUDGET_EXCEEDED, f"no {exhausted} left")
                break
            try:
                observation = self._backend.run(tool, parsed, self.budget.left().wall_ms / 1000)
            except ToolFailure as error:
                failure = error
                if error.code is not ErrorCode.TIMEOUT:
                    break
            else:
                evidence = self._record(spec, parsed, observation, call_id)
                return ToolResult[Any](
                    ok=True,
                    data=observation.data,
                    source=self._backend.source,
                    cost_class=spec.cost,
                    elapsed_ms=int((time.monotonic() - started) * 1000),
                    evidence_ids=[evidence.evidence_id],
                )
        assert failure is not None
        gap = [self._record_gap(spec, parsed, failure, call_id)] if failure.code in _SOURCE_GAPS else []
        return fail(failure.code, failure.message, gap)

    def _fail(
        self,
        code: ErrorCode,
        message: str,
        cost: CostClass,
        started: float,
        call_id: str,
        tool: str,
        evidence_ids: list[str] | None = None,
    ) -> ToolResult[Any]:
        audit.warning("call=%s tool=%s code=%s reason=%s", call_id, tool, code, message)
        return ToolResult[Any](
            ok=False,
            error=ToolError.of(code, message),
            source=self._backend.source,
            cost_class=cost,
            elapsed_ms=int((time.monotonic() - started) * 1000),
            evidence_ids=evidence_ids or [],
        )

    def _record(self, spec: ToolSpec, args: Any, observation: Observation, call_id: str) -> Evidence:
        finding = spec.describe(args, observation.data)
        evidence = Evidence(
            evidence_id=self._id(
                spec, args, observation.observed_at, observation.data.model_dump(mode="json")
            ),
            observed_at=observation.observed_at,
            available_at=observation.available_at,
            complete=observation.complete,
            source_id=spec.source,
            kind=spec.kind,
            subject=finding.subject,
            window=getattr(observation.data, "covers", None) or getattr(args, "window", None) or self._window,
            summary=finding.summary,
            values=finding.values,
            anomalous=finding.anomalous,
            produced_by=call_id,
        )
        self.evidence[evidence.evidence_id] = evidence
        return evidence

    def _record_gap(self, spec: ToolSpec, args: Any, failure: ToolFailure, call_id: str) -> str:
        now = self._backend.now()
        evidence = Evidence(
            evidence_id=self._id(spec, args, now, {"error": failure.code}),
            observed_at=now,
            available_at=now,
            complete=False,
            source_id=spec.source,
            kind="source_unavailable",
            subject=spec.source,
            window=getattr(args, "window", None) or self._window,
            summary=f"{spec.name}: {failure.message}",
            values={"error": failure.code.value, "source_answered": "yes" if failure.no_data else "no"},
            anomalous=False,
            produced_by=call_id,
        )
        self.evidence[evidence.evidence_id] = evidence
        return evidence.evidence_id

    def _id(self, spec: ToolSpec, args: Any, observed_at: datetime, fields: dict[str, JsonValue]) -> str:
        return evidence_id(
            run_id=self._run_id,
            snapshot_id=self._backend.snapshot_id,
            tool=spec.name,
            args=args.model_dump(mode="json"),
            observed_at=observed_at,
            fields=fields,
        )
