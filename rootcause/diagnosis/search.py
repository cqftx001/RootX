"""Finds the cause without a model: always does the check that tells most of the open hypotheses apart."""

from itertools import combinations

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import facts as f
from rootcause.diagnosis import report
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.checks import Check, available
from rootcause.diagnosis.verify import HYPOTHESES, verify

# What each check can establish, by the names in ``verify``.
SHOWS = {
    "consumer_group": {"consumer_gone", "consumer_checked", "still_queued"},
    "worker_up": {"worker_stopped"},
    "arrivals": {"arrivals_surged"},
    "consumption": {"consumption_held", "consumption_fell"},
    "backlog": {"backlog_grew"},
    "statements": {"page_degraded"},
    "indexes": {"index_missing"},
    "follower_plan": {"page_avoids_index"},
}
# Which hypotheses the outcome speaks for or against.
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
        options = [
            check
            for check in available(case, done)
            if ABOUT.get(check.name, set()) & {*undecided, *unsure}
            and (check.name != "backlog" or f.usual_arrivals_known(case))  # it is measured against them
        ]
        if not options or not (undecided or unsure):
            confirmed = [kind for kind, verdict in verdicts.items() if verdict.status == "confirmed"]
            return report.conclude(case, limit, confirmed, route="search", reason=reason)
        open_facts = [verdicts[kind].needed for kind in undecided] + [verdicts[k].unknown for k in unsure]
        best = min(options, key=lambda check: _rank(check, undecided, open_facts))
        best.run(case)
        done.add(best.name)


def _rank(
    check: Check, undecided: list[str], open_facts: list[tuple[str, ...]]
) -> tuple[int, int, int, int, str]:
    """Plan 7.2: pairs of open hypotheses told apart, open facts covered, cost, name."""
    about, shows = ABOUT[check.name], SHOWS[check.name]
    pairs = sum((a in about) != (b in about) for a, b in combinations(undecided, 2))
    covered = sum(len(shows.intersection(facts)) for facts in open_facts)
    return -pairs, -covered, check.heavy, check.calls, check.name
