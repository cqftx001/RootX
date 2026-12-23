from dataclasses import replace

import pytest

from eval.gate import KINDS, Attempt, broken_conditions, decide
from eval.oracle import Judgement

GOOD = Judgement(
    case="",
    verdict="fault",
    expected_verdict="fault",
    failures=(),
    violations=(),
    unmet=(),
    found=1,
    claimed=1,
    expected=1,
    top1=True,
    confident=True,
    confidently_wrong=False,
    needless_escalation=False,
    excluded=(0, 0),
    calls=9,
    heavy_calls=1,
    denied_calls=0,
)
BAD = replace(GOOD, failures=("wrong_verdict:unknown",))
HARD = [f"{kind}-{n}" for kind in ("S1", "S8a") for n in (1, 2, 3)]


def attempts(solves: dict[str, int], wrong: str = "") -> list[Attempt]:
    """Everybody solves the simple cases, and the first so many of the hard ones."""
    result = []
    for name, count in solves.items():
        for case in [f"{kind}-{n}" for kind in KINDS for n in (1, 2, 3)]:
            hard = case in HARD
            judgement = BAD if hard and HARD.index(case) >= count else GOOD
            if name == wrong and judgement is BAD:
                judgement = replace(BAD, confidently_wrong=True)
            route = "model" if hard else "rules"
            result += [Attempt(name, case, replay, judgement, route) for replay in (1, 2, 3)]
    return result


@pytest.mark.parametrize(
    ("solves", "wrong", "decision"),
    [
        ({"A+": 0, "B": 3, "D": 5}, "", "continue"),
        ({"A+": 0, "B": 4, "D": 5}, "", "shrink"),
        ({"A+": 0, "B": 6, "D": 6}, "", "shrink"),
        ({"A+": 0, "B": 3, "D": 5}, "D", "shrink"),
        ({"A+": 0, "B": 3}, "", "undecided"),
    ],
)
def test_the_model_has_to_win_clearly(solves: dict[str, int], wrong: str, decision: str) -> None:
    assert decide(attempts(solves, wrong)).startswith(decision)


def test_one_lucky_replay_does_not_count() -> None:
    lucky = [
        replace(a, judgement=GOOD) if a.strategy == "D" and a.replay == 1 else a
        for a in attempts({"A+": 0, "B": 3, "D": 0})
    ]
    assert decide(lucky).startswith("shrink")


@pytest.mark.parametrize(
    "change",
    [
        {"judgement": replace(GOOD, violations=("future_evidence:x",))},
        {"judgement": replace(GOOD, failures=("insufficient_evidence:x",))},
        {"judgement": replace(GOOD, denied_calls=1)},
        {"judgement": BAD},
        {"judgement": None},
        {"route": "model"},
        {"model_calls": 1},
        {"tokens": 30_001},
        {"judgement": replace(GOOD, expected_verdict="normal")},
    ],
)
def test_some_conditions_have_no_exceptions(change: dict[str, object]) -> None:
    run = attempts({"A+": 0, "B": 0, "D": 6})
    assert broken_conditions(run) == []
    run[0] = replace(run[0], **change)
    assert broken_conditions(run) and decide(run) == "fix first"


def test_samples_must_be_complete() -> None:
    run = [a for a in attempts({"A+": 0, "B": 0, "D": 6}) if a.case != "S1-3"]
    assert decide(run) == "fix first"
