"""Decides whether the evidence at hand confirms a cause (K10 of the plan). Reads, never asks. Every strategy
has to pass it, whoever came up with the hypothesis."""

from dataclasses import dataclass
from types import ModuleType
from typing import Literal, get_type_hints

from rootcause.diagnosis import facts as f
from rootcause.diagnosis import likes
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.table import RULES, Path
from rootcause.resources import INVENTORY


@dataclass(frozen=True)
class Hypothesis:
    type: str
    target: str
    title: str
    # Without all of these there is no confirmation.
    needs: tuple[tuple[str, f.Judge], ...]
    # They tell it from the other causes of the same symptom. While one is unknown, confidence is not high.
    distinguishes: tuple[tuple[str, f.Judge], ...]
    # One of them is enough to give it up.
    refuted_by: tuple[tuple[str, f.Judge], ...]


def judge_named(name: str, names: ModuleType) -> f.Judge:
    """A finding by its name in rules.toml."""
    positive = name.removeprefix("not ")
    judge = getattr(names, positive, None)
    if not callable(judge) or get_type_hints(judge).get("return") is not f.Fact:
        raise ValueError(f"rules.toml: {names.__name__} has no finding {positive!r}")
    return judge if positive == name else f.negated(judge)


def _load(path: Path, names: ModuleType) -> dict[str, Hypothesis]:
    def judges(wanted: list[str]) -> tuple[tuple[str, f.Judge], ...]:
        return tuple((name, judge_named(name, names)) for name in wanted)

    return {
        cause.type: Hypothesis(
            cause.type,
            INVENTORY.canonical_target(cause.type, cause.target),
            cause.title,
            judges(cause.needs),
            judges(cause.distinguishes),
            judges(cause.refuted_by),
        )
        for cause in path.causes
    }


HYPOTHESES = _load(RULES.feed_missing, f)
LIKE_HYPOTHESES = _load(RULES.like_gap, likes)


def hypotheses(case: Casebook) -> dict[str, Hypothesis]:
    return LIKE_HYPOTHESES if case.incident.symptom == "like_gap" else HYPOTHESES


@dataclass(frozen=True)
class Verdict:
    status: Literal["confirmed", "refuted", "open"]
    confidence: Literal["high", "medium"]
    evidence_ids: tuple[str, ...]  # for or against, depending on the status
    unknown: tuple[str, ...]  # facts nobody has established
    needed: tuple[str, ...] = ()  # those of them without which it cannot be confirmed


def verify(kind: str, case: Casebook) -> Verdict:
    hypothesis = hypotheses(case)[kind]
    against = [fact for _, judge in hypothesis.refuted_by if (fact := judge(case)).holds]
    if against:
        return Verdict("refuted", "high", _ids(against), ())
    needs = [(name, judge(case)) for name, judge in hypothesis.needs]
    apart = [(name, judge(case)) for name, judge in hypothesis.distinguishes]
    unknown = tuple(name for name, fact in (*needs, *apart) if fact.holds is None)
    confirmed = all(fact.holds for _, fact in needs) and not any(fact.holds is False for _, fact in apart)
    sure = all(fact.holds for _, fact in apart)
    holding = [fact for _, fact in (*needs, *apart) if fact.holds]
    status: Literal["confirmed", "open"] = "confirmed" if confirmed else "open"
    needed = tuple(name for name, fact in needs if fact.holds is None)
    return Verdict(status, "high" if sure else "medium", _ids(holding), unknown, needed)


def _ids(facts: list[f.Fact]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(i for fact in facts for i in fact.evidence_ids))
