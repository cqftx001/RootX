"""``python -m eval routes``: which samples the rules settle, which they hand on, and for what reason. A
sample that takes another way than written down here fails, also if its report is right, and so does one that
is not solved: when the rules for likes give up, the report still says "rules"."""

from collections.abc import Mapping
from dataclasses import dataclass

from eval.cases import CASES
from eval.oracle import judge
from eval.runner import run
from eval.samples import Sample, load
from rootcause.diagnosis.engine import STRATEGIES

# None: the rules settle it. Otherwise the reason they hand it on for (plan 7.0).
EXPECTED: dict[str, str | None] = {
    # One fault that the rules know, or none.
    "F01": None,
    "F08": None,
    "F09": None,
    "F15": None,
    "F08L": None,
    "N01": None,
    "N02": None,
    "N02e": None,
    "S9": None,  # since T1.7 the table has a branch for it
    # The plan expected these to be handed on. The rules find the cause without that: a harmless restart does
    # not mislead them (S5), one cause of two symptoms is one fault (S13a), and no cause is read from the logs
    # (S8l). See docs/execution/T1.8.md and T1.9.md.
    "S5": None,
    "S13a": None,
    "S8l": None,
    "S13b": "multi_anomaly",
    "S8a": "missing_data",
    "S8b": "missing_data",
    "S1": "rule_refuted",
    "S14": "budget_insufficient",
}

UNSOLVED = {"N02e-1": "unknown"}  # known, with the answer it gets instead, see docs/execution/T1.1.md
KINDS = {case.name: case.kind for case in CASES}


@dataclass(frozen=True)
class Taken:
    route: str
    reasons: tuple[str, ...]
    calls: int
    heavy_calls: int
    tokens: int
    verdict: str
    passed: bool
    asked: int  # tool calls that ran, as the runner saw them
    allowed: int

    def wrong(self, expected: str | None) -> str | None:
        """How the way differs from the expected one."""
        wanted = ("search", (expected,)) if expected else ("rules", ())
        if (self.route, self.reasons) != wanted:
            return f"expected {wanted[0]} {expected or ''}".strip()
        if self.tokens:
            return "used a model"
        return "asked more than its budget" if self.asked > self.allowed else None


def take(sample: Sample) -> Taken:
    """The default strategy. Its calls are counted by the runner, over the rules and the search together."""
    done = run(STRATEGIES["search"], sample)
    verdict = judge(sample, done)
    return Taken(
        route=done.report.route,
        reasons=tuple(reason.kind for reason in done.report.escalation_reasons),
        calls=verdict.calls,
        heavy_calls=verdict.heavy_calls,
        tokens=done.report.cost.tokens,
        verdict=verdict.verdict,
        passed=verdict.passed,
        asked=len(done.calls),
        allowed=sample.case.budget.calls,
    )


def table(taken: Mapping[str, Taken]) -> str:
    lines = ["sample  route  reason  calls (heavy)  solved"]
    for name, way in taken.items():
        parts = [name, way.route, ",".join(way.reasons) or "-", f"{way.calls} ({way.heavy_calls})"]
        parts.append("yes" if way.passed else "no, as known" if way.verdict == UNSOLVED.get(name) else "NO")
        if wrong := way.wrong(EXPECTED[KINDS[name]]):
            parts.append(f"WRONG WAY: {wrong}")
        lines.append("  ".join(parts))
    lines.append("")
    groups: dict[tuple[str, str], list[Taken]] = {}
    for way in taken.values():
        groups.setdefault((way.route, ",".join(way.reasons) or "-"), []).append(way)
    for (route, reason), group in sorted(groups.items()):
        solved, calls = sum(way.passed for way in group), sum(way.calls for way in group) / len(group)
        lines.append(f"{route} {reason}: {len(group)}, {solved} solved, {calls:.1f} calls on average")
    return "\n".join(lines)


def main() -> int:
    samples = load()
    missing = [name for name, sample in samples.items() if isinstance(sample, str)]
    taken = {name: take(sample) for name, sample in samples.items() if isinstance(sample, Sample)}
    print(table(taken))
    for name in missing:
        print(f"{name}: no sample")
    wrong = [name for name, way in taken.items() if way.wrong(EXPECTED[KINDS[name]])]
    unsolved = [name for name, way in taken.items() if not way.passed and way.verdict != UNSOLVED.get(name)]
    return bool(missing or wrong or unsolved)
