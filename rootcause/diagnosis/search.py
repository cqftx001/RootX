"""Finds the cause without a model: always does the check that tells most of the open hypotheses apart."""

from itertools import combinations

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import report
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.checks import Check, available
from rootcause.diagnosis.verify import HYPOTHESES, verify

# Which hypotheses the outcome of a check speaks for or against.
ABOUT = {
    "consumer_group": {"kafka.consumer_down"},
    "worker_up": {"kafka.consumer_down"},
    "arrivals": {"traffic.surge"},
    "consumption": {"traffic.surge", "mysql.missing_index"},
    "backlog": {"traffic.surge"},
    "statements": {"mysql.missing_index"},
    "indexes": {"mysql.missing_index"},
    "follower_plan": {"mysql.missing_index"},
}


def search(case: Casebook, limit: Budget, reason: EscalationReason) -> RootCauseReport:
    done: set[str] = set()
    while True:
        verdicts = {kind: verify(kind, case) for kind in HYPOTHESES}
        undecided = [kind for kind, verdict in verdicts.items() if verdict.status == "open"]
        # A confirmed one with facts missing is worth more checks, too.
        unsure = [kind for kind, v in verdicts.items() if v.status == "confirmed" and v.confidence != "high"]
        options = [c for c in available(case, done) if ABOUT.get(c.name, set()) & {*undecided, *unsure}]
        if not options or not (undecided or unsure):
            confirmed = [kind for kind, verdict in verdicts.items() if verdict.status == "confirmed"]
            return report.conclude(case, limit, confirmed, reason=reason)
        best = min(options, key=lambda check: _rank(check, undecided))
        best.run(case)
        done.add(best.name)


def _rank(check: Check, undecided: list[str]) -> tuple[int, int, int, str]:
    about = ABOUT[check.name]
    pairs = sum((a in about) != (b in about) for a, b in combinations(undecided, 2))
    return -pairs, check.heavy, check.calls, check.name
