"""``python -m eval compare``: runs the strategies on the same samples and applies the gate."""

import json
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime

from eval.gate import REPLAYS, Attempt, broken_conditions, confidently_wrong, decide, solved
from eval.oracle import judge
from eval.runner import Strategy, run
from eval.samples import Sample, load
from lab.config import STATE
from rootcause.diagnosis.engine import diagnose
from rootcause.diagnosis.planner import Completion, Model, plan_with
from rootcause.diagnosis.search import search


class Counted:
    """Counts what the model is asked, instead of believing the report."""

    def __init__(self, model: Model) -> None:
        self._model = model
        self.calls = self.tokens = 0

    def complete(self, system: str, user: str, timeout: float) -> Completion:
        self.calls += 1
        answer = self._model.complete(system, user, timeout)
        self.tokens += answer.tokens
        return answer


def strategies(model: Model | None) -> dict[str, Callable[[Counted | None], Strategy]]:
    found: dict[str, Callable[[Counted | None], Strategy]] = {
        "A+": lambda _: lambda incident, box: diagnose(incident, box),
        "B": lambda _: lambda incident, box: diagnose(incident, box, search),
    }
    if model:
        found["D"] = lambda counted: lambda incident, box: diagnose(incident, box, plan_with(counted))
    return found


def attempt(
    name: str,
    make: Callable[[Counted | None], Strategy],
    sample: Sample,
    replay: int,
    model: Model | None,
) -> Attempt:
    counted = Counted(model) if model else None
    started = time.monotonic()
    judgement, route, error = None, "", ""
    try:
        submission = run(make(counted), sample)
        judgement, route = judge(sample, submission), submission.report.route
    except Exception as failure:  # a strategy that crashes has failed this sample, not the comparison
        error = f"{type(failure).__name__}: {failure}"
    return Attempt(
        strategy=name,
        case=sample.case.name,
        replay=replay,
        judgement=judgement,
        route=route,
        model_calls=counted.calls if counted else 0,
        tokens=counted.tokens if counted else 0,
        elapsed_ms=int((time.monotonic() - started) * 1000),
        error=error,
    )


def compare(samples: dict[str, Sample], model: Model | None) -> list[Attempt]:
    return [
        attempt(name, make, sample, replay, model)
        for name, make in strategies(model).items()
        for sample in samples.values()
        for replay in range(1, REPLAYS + 1)
    ]


def table(attempts: list[Attempt]) -> str:
    lines = ["strategy  sample  passed  verdict  calls (heavy)  tokens  why not"]
    for name, case in dict.fromkeys((a.strategy, a.case) for a in attempts):
        group = [a for a in attempts if (a.strategy, a.case) == (name, case)]
        judged = [a.judgement for a in group if a.judgement]
        verdicts = "/".join(sorted({j.verdict for j in judged})) or "-"
        calls = "/".join(sorted({f"{j.calls} ({j.heavy_calls})" for j in judged})) or "-"
        tokens = "/".join(str(a.tokens) for a in group) if any(a.tokens for a in group) else "0"
        why = Counter(p for j in judged for p in (*j.failures, *j.violations, *j.unmet))
        why.update(a.error for a in group if a.error)
        passed = sum(a.passed for a in group)
        reasons = ", ".join(why)
        lines.append(f"{name:8}  {case:6}  {passed}/{len(group)}  {verdicts}  {calls}  {tokens}  {reasons}")
    for name in dict.fromkeys(a.strategy for a in attempts):
        wrong = confidently_wrong(attempts, name)
        lines.append(f"{name}: {len(solved(attempts, name))}/6 escalated solved, {wrong} confidently wrong")
    return "\n".join([*lines, *broken_conditions(attempts), f"decision: {decide(attempts)}"])


def main(model: Model | None = None) -> int:
    samples = {name: sample for name, sample in load().items() if isinstance(sample, Sample)}
    attempts = compare(samples, model)
    folder = STATE / "results"
    folder.mkdir(parents=True, exist_ok=True)
    file = folder / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    file.write_text(json.dumps([asdict(a) for a in attempts], indent=1), encoding="utf-8")
    print(table(attempts))
    print(file)
    return 0
