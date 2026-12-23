"""The cheapest strategy to write down: every check there is, always in the same order, then a look at what is
confirmed. What the business state settles by itself is settled the same way as in the rules."""

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import RootCauseReport
from rootcause.diagnosis import report, rules
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.checks import CHECKS, available
from rootcause.diagnosis.verify import HYPOTHESES, verify

ORDER = [name for name in CHECKS if name != "changes"]  # no cause rests on the change log


def diagnose(case: Casebook, limit: Budget) -> RootCauseReport:
    known = rules.business(case, limit)
    if isinstance(known, RootCauseReport):
        return known
    done: set[str] = set()
    for name in ORDER:
        if CHECKS[name] in available(case, done):
            CHECKS[name].run(case)
            done.add(name)
    confirmed = [kind for kind in HYPOTHESES if verify(kind, case).status == "confirmed"]
    return report.conclude(case, limit, confirmed)
