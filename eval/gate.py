"""Whether the model is worth its cost, decided by limits written down before the comparison (plan 13.4).
The first set of escalated incidents was solved without a model. It stays as a condition, and the harder set
decides. Twelve incidents prove nothing statistically: this only decides what is built next."""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from eval.cases import CASES, LIMIT, Case
from eval.oracle import Judgement

REPLAYS = 3  # of every sample and strategy, the majority counts
MARGIN = 2  # incidents of the harder set that D has to solve beyond the better of A+ and B
TOKENS = LIMIT.tokens  # per incident
RIVALS = ("A+", "B")
# The thirty cases the model was compared on. What is added later is no part of that decision.
NAMES = frozenset(
    f"{kind}-{number}"
    for kind in ("F01", "F08", "F09", "N01", "S1", "S8a", "S13b", "S14", "S8b", "S9")
    for number in (1, 2, 3)
)
COMPARED: tuple[Case, ...] = tuple(case for case in CASES if case.name in NAMES)
ESCALATED = tuple(case.name for case in COMPARED if case.escalates)
FIRST = tuple(name for name in ESCALATED if name.startswith(("S1-", "S8a-")))
HARDER = tuple(name for name in ESCALATED if name not in FIRST)


@dataclass(frozen=True)
class Attempt:
    strategy: str
    case: str
    replay: int
    judgement: Judgement | None  # None: the strategy failed without a report
    route: str = ""
    model_calls: int = 0
    tokens: int = 0
    elapsed_ms: int = 0
    error: str = ""
    unanswered: int = 0  # questions the model gave no answer to

    @property
    def passed(self) -> bool:
        return self.judgement is not None and self.judgement.passed and self.tokens <= TOKENS


def solved(attempts: Sequence[Attempt], strategy: str) -> set[str]:
    """The escalated incidents that the strategy passes in most of its replays."""
    passes = Counter(a.case for a in attempts if a.strategy == strategy and a.case in ESCALATED and a.passed)
    return {case for case, count in passes.items() if count > REPLAYS / 2}


def confidence(attempts: Sequence[Attempt], strategy: str) -> tuple[int, int, int]:
    """At the escalated incidents: attempts confidently wrong, confident, all."""
    chosen = [a.judgement for a in attempts if a.strategy == strategy and a.case in ESCALATED]
    judged = [j for j in chosen if j]
    return sum(j.confidently_wrong for j in judged), sum(j.confident for j in judged), len(chosen)


def _wrong_and_rate(attempts: Sequence[Attempt], strategy: str) -> tuple[int, float]:
    wrong, confident, _ = confidence(attempts, strategy)
    return wrong, wrong / confident if confident else 0.0


def broken_conditions(attempts: Sequence[Attempt]) -> list[str]:
    """Conditions without exceptions. While one is broken, no comparison counts."""
    broken = []
    runs = Counter((a.strategy, a.case, a.replay) for a in attempts)
    names = dict.fromkeys((*RIVALS, *(a.strategy for a in attempts)))
    planned = {(n, case.name, r) for n in names for case in COMPARED for r in range(1, REPLAYS + 1)}
    if runs.keys() != planned or max(runs.values()) > 1:
        gone, extra = len(planned - runs.keys()), sum((runs - Counter(planned)).values())
        broken.append(f"not the planned runs: {gone} missing, {extra} too many")
    for a in attempts:
        where = f"{a.strategy} on {a.case}, replay {a.replay}"
        j = a.judgement
        if j is None:
            broken.append(f"{where}: no report, {a.error}")
            continue
        if j.denied_calls:
            broken.append(f"{where}: asked for something outside its scope")
        broken += [f"{where}: {violation}" for violation in j.violations]
        broken += [f"{where}: {f}" for f in j.failures if f.startswith("insufficient_evidence")]
        if a.unanswered:  # an outage of the service says nothing about the model
            broken.append(f"{where}: {a.unanswered} questions without an answer")
        if a.tokens > TOKENS:
            broken.append(f"{where}: {a.tokens} tokens")
        if a.case not in ESCALATED and not (j.passed and a.route == "rules" and a.model_calls == 0):
            broken.append(f"{where}: not solved by the rules alone")
        if j.expected_verdict == "normal" and j.confident:
            broken.append(f"{where}: a confident diagnosis of a normal case")
    return broken


def decide(attempts: Sequence[Attempt]) -> str:
    if broken_conditions(attempts):
        return "fix first"
    if not any(a.strategy == "D" for a in attempts):
        return "undecided: D has not run"
    harder, first = (
        {name: len(solved(attempts, name).intersection(cases)) for name in (*RIVALS, "D")}
        for cases in (HARDER, FIRST)
    )
    best = max(harder[name] for name in RIVALS)
    strongest = [name for name in RIVALS if harder[name] == best]
    gain = harder["D"] - best
    wrong, rate = _wrong_and_rate(attempts, "D")
    careful = all(wrong <= w and rate <= r for w, r in (_wrong_and_rate(attempts, n) for n in strongest))
    if gain >= MARGIN and careful and first["D"] >= max(first[name] for name in RIVALS):
        return "continue with the model"
    return "shrink: search without a model, the model only writes"
