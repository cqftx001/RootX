"""Whether the model is worth its cost, decided by limits written down before the first comparison
(plan 13.4). Six incidents prove nothing statistically: this only decides what is built next."""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from eval.oracle import LIMIT, Judgement

REPLAYS = 3  # of every sample and strategy, the majority counts
SAMPLES_PER_KIND = 3
KINDS = ("F01", "F08", "F09", "N01", "S1", "S8a")
MARGIN = 2  # escalated incidents that D has to solve beyond the better of A+ and B
TOKENS = LIMIT.tokens  # per incident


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

    @property
    def kind(self) -> str:
        return self.case.partition("-")[0]

    @property
    def escalated_kind(self) -> bool:
        return self.kind.startswith("S")

    @property
    def passed(self) -> bool:
        return self.judgement is not None and self.judgement.passed


def solved(attempts: Sequence[Attempt], strategy: str) -> set[str]:
    """The escalated incidents that the strategy passes in most of its replays."""
    passes = Counter(a.case for a in attempts if a.strategy == strategy and a.escalated_kind and a.passed)
    return {case for case, count in passes.items() if count > REPLAYS / 2}


def confidently_wrong(attempts: Sequence[Attempt], strategy: str) -> int:
    chosen = [a.judgement for a in attempts if a.strategy == strategy and a.escalated_kind]
    return sum(j.confidently_wrong for j in chosen if j)


def broken_conditions(attempts: Sequence[Attempt]) -> list[str]:
    """Conditions without exceptions. While one is broken, no comparison counts."""
    broken = []
    cases = {a.case for a in attempts}
    for kind in KINDS:
        if sum(case.startswith(f"{kind}-") for case in cases) < SAMPLES_PER_KIND:
            broken.append(f"fewer than {SAMPLES_PER_KIND} samples of {kind}")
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
        if a.tokens > TOKENS:
            broken.append(f"{where}: {a.tokens} tokens")
        if not a.escalated_kind and not (j.passed and a.route == "rules" and a.model_calls == 0):
            broken.append(f"{where}: not solved by the rules alone")
        if j.expected_verdict == "normal" and j.confident:
            broken.append(f"{where}: a confident diagnosis of a normal case")
    return broken


def decide(attempts: Sequence[Attempt]) -> str:
    if broken_conditions(attempts):
        return "fix first"
    if not any(a.strategy == "D" for a in attempts):
        return "undecided: D has not run"
    rivals = {name: len(solved(attempts, name)) for name in ("A+", "B")}
    best = max(rivals.values())
    # Among equals, the one with fewer confident mistakes is the stronger rival.
    mistakes = min(confidently_wrong(attempts, name) for name, count in rivals.items() if count == best)
    gain = len(solved(attempts, "D")) - best
    if gain >= MARGIN and confidently_wrong(attempts, "D") <= mistakes:
        return "continue with the model"
    return "shrink: search without a model, the model only writes"
