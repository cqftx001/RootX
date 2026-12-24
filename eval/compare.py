"""``python -m eval compare``: runs the strategies on the same samples and applies the gate."""

import json
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import UTC, datetime

from eval.gate import FIRST, HARDER, NAMES, REPLAYS, Attempt, broken_conditions, confidence, decide, solved
from eval.oracle import judge
from eval.runner import Strategy, StrategyFailed, run
from eval.samples import Sample, load
from lab.config import STATE
from rootcause.diagnosis.engine import STRATEGIES, diagnose
from rootcause.diagnosis.planner import Completion, Model, ModelFailure, plan_with

PARALLEL = 4


class Counted:
    """Counts what the model is asked, instead of believing the report."""

    def __init__(self, model: Model) -> None:
        self._model = model
        self.calls = self.tokens = self.unanswered = 0

    def complete(self, system: str, user: str, timeout: float, max_tokens: int) -> Completion:
        self.calls += 1
        try:
            answer = self._model.complete(system, user, timeout, max_tokens)
        except ModelFailure:
            self.unanswered += 1
            raise
        self.tokens += answer.tokens
        return answer


def strategies(model: Model | None) -> dict[str, Callable[[Counted | None], Strategy]]:
    found: dict[str, Callable[[Counted | None], Strategy]] = {
        "A": lambda _: STRATEGIES["fixed"],
        "A+": lambda _: STRATEGIES["rules"],
        "B": lambda _: STRATEGIES["search"],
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
    judgement, route, error, elapsed = None, "", "", 0
    try:
        submission = run(make(counted), sample)
        elapsed, route = submission.elapsed_ms, submission.report.route
        judgement = judge(sample, submission)
    except StrategyFailed as failure:  # it has failed this sample, not the comparison
        error, elapsed = str(failure), failure.elapsed_ms
    return Attempt(
        strategy=name,
        case=sample.case.name,
        replay=replay,
        judgement=judgement,
        route=route,
        model_calls=counted.calls if counted else 0,
        tokens=counted.tokens if counted else 0,
        elapsed_ms=elapsed,
        error=error,
        unanswered=counted.unanswered if counted else 0,
    )


def compare(samples: dict[str, Sample], model: Model | None) -> list[Attempt]:
    planned = [
        (name, make, sample, replay, model)
        for name, make in strategies(model).items()
        for sample in samples.values()
        for replay in range(1, REPLAYS + 1)
    ]
    with ThreadPoolExecutor(PARALLEL) as pool:  # nearly all of the time is spent waiting for the model
        return list(pool.map(lambda parts: attempt(*parts), planned))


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
        wrong, sure, all_of_them = confidence(attempts, name)
        right = solved(attempts, name)
        lines.append(
            f"{name}: {len(right & {*HARDER})}/{len(HARDER)} of the harder and {len(right & {*FIRST})}/"
            f"{len(FIRST)} of the first escalated incidents solved; of {all_of_them} "
            f"attempts at them {sure} were confident, {wrong} of those wrong"
        )
    # Strategy A and some of the cases came later than the gate, and are no part of it.
    gated = [a for a in attempts if a.strategy != "A" and a.case in NAMES]
    return "\n".join([*lines, *broken_conditions(gated), f"decision: {decide(gated)}"])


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
