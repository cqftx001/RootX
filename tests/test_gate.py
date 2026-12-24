from dataclasses import replace

import pytest

from eval.cases import CASES
from eval.gate import COMPARED, FIRST, HARDER, NAMES, Attempt, broken_conditions, decide, solved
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


def attempts(solves: dict[str, int], wrong: str = "") -> list[Attempt]:
    """Everybody solves all other cases, and the first so many of the harder set."""
    result = []
    for name, count in solves.items():
        for case in [case.name for case in COMPARED]:
            hard = case in (*FIRST, *HARDER)
            judgement = BAD if case in HARDER and HARDER.index(case) >= count else GOOD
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


def test_the_first_set_may_not_get_worse() -> None:
    run = attempts({"A+": 0, "B": 3, "D": 5})
    assert decide(run).startswith("continue")
    lost = [replace(a, judgement=BAD) if (a.strategy, a.case) == ("D", FIRST[0]) else a for a in run]
    assert decide(lost).startswith("shrink")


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
        {"unanswered": 1},
        {"judgement": replace(GOOD, expected_verdict="normal")},
    ],
)
def test_some_conditions_have_no_exceptions(change: dict[str, object]) -> None:
    run = attempts({"A+": 0, "B": 0, "D": 6})
    assert broken_conditions(run) == []
    run[0] = replace(run[0], **change)
    assert broken_conditions(run) and decide(run) == "fix first"


def test_only_the_planned_runs_count() -> None:
    run = attempts({"A+": 0, "B": 6, "D": 6})
    lost = [a for a in run if not (a.strategy == "B" and a.case in HARDER and a.replay > 1)]
    assert decide(run).startswith("shrink")
    for wrong in (
        lost,
        [a for a in run if a.case != "S1-3"],
        [a for a in run if a.strategy != "B"],
        [*run, run[-1]],
        [*run, replace(run[-1], case="S99-1")],
    ):
        assert decide(wrong) == "fix first"
    assert len(solved([*run, *(replace(run[-1], case="S99-1", replay=r) for r in (1, 2, 3))], "D")) == 12


def test_fewer_confident_answers_do_not_hide_the_mistakes_among_them() -> None:
    """One mistake each, but B was confident in all of its attempts and D only in that one."""
    run = attempts({"A+": 0, "B": 3, "D": 5})
    for name, others in (("B", True), ("D", False)):
        mine = [i for i, a in enumerate(run) if a.strategy == name and a.case in HARDER]
        for i in mine:
            run[i] = replace(run[i], judgement=replace(run[i].judgement, confident=others))
        worst = replace(BAD, confident=True, confidently_wrong=True)
        run[mine[-1]] = replace(run[mine[-1]], judgement=worst)
    assert decide(run).startswith("shrink")


def test_later_cases_do_not_reopen_the_decision() -> None:
    """Thirty were compared, 18 of them escalated."""
    assert {case.name for case in COMPARED} == NAMES and len(COMPARED) == 30
    assert "S1-4" not in NAMES and len((*FIRST, *HARDER)) == 18
    assert {"S5", "S13a", "F15"} <= {case.kind for case in CASES} - {case.kind for case in COMPARED}
