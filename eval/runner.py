"""Lets a strategy work on one sample and writes down what it did. The strategy gets the incident and the
tools, never the case, the truth or the recording itself."""

import time
import uuid
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from pydantic import JsonValue

from eval.oracle import Call, Submission
from eval.samples import Sample
from rootcause.contracts.base import ErrorCode, ToolResult
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.contracts.incident import Incident
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox

type Strategy = Callable[[Incident, Toolbox], RootCauseReport]


class TracedToolbox(Toolbox):
    def __init__(self, **parts: Any) -> None:
        super().__init__(**parts)
        self.calls: list[Call] = []

    def call(self, tool: str, args: dict[str, JsonValue]) -> ToolResult[Any]:
        call = Call(tool, deepcopy(args))  # the strategy may go on to change them
        result = super().call(tool, args)
        if not (result.error and result.error.code is ErrorCode.BUDGET_EXCEEDED):  # that one never ran
            self.calls.append(call)
        return result


class StrategyFailed(Exception):
    def __init__(self, elapsed_ms: int, message: str) -> None:
        super().__init__(message)
        self.elapsed_ms = elapsed_ms


def _since(started: float) -> int:
    return int((time.monotonic() - started) * 1000)


def run(strategy: Strategy, sample: Sample) -> Submission:
    incident, run_id = sample.snapshot.incident, str(uuid.uuid4())
    box = TracedToolbox(
        run_id=run_id,
        scope=sample.snapshot.scope,
        window=incident.window,
        baseline=incident.baseline,
        budget=BudgetMeter(sample.case.budget),
        backend=ReplayBackend(sample.snapshot, unavailable=sample.case.hidden),
    )
    started = time.monotonic()
    try:
        report = strategy(incident, box)
    except Exception as error:
        raise StrategyFailed(_since(started), f"{type(error).__name__}: {error}") from error
    elapsed = _since(started)
    return Submission(
        run_id, report, tuple(box.calls), tuple(box.evidence.values()), box.budget.left(), elapsed
    )
