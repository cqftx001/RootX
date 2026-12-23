"""One incident from start to end: the rules, and if they give up, whoever is asked next."""

from collections.abc import Callable

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.contracts.incident import Incident
from rootcause.diagnosis import fixed, like_rules, report, rules
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.search import search
from rootcause.tools.toolbox import Toolbox

type Escalation = Callable[[Casebook, Budget, EscalationReason], RootCauseReport]
type Strategy = Callable[[Incident, Toolbox], RootCauseReport]


def diagnose(incident: Incident, tools: Toolbox, escalate: Escalation | None = None) -> RootCauseReport:
    """Without ``escalate`` the rules stand alone and say so when they do not know."""
    limit = tools.budget.left()
    case = Casebook(incident, tools)
    likes = incident.symptom == "like_gap"
    outcome = like_rules.diagnose(case, limit) if likes else rules.diagnose(case, limit)
    if isinstance(outcome, RootCauseReport):
        return outcome
    if escalate and not likes:  # the rules for likes have asked all there is to ask
        return escalate(case, limit, outcome)
    return report.write(
        case,
        limit,
        verdict="unknown",
        finding="规则无法判定",
        evidence_ids=outcome.evidence_ids,
        candidates=outcome.candidates,
        unknown_reason=outcome.note,
        unknowns=[f"数据源 {source} 不可用" for source in case.down] or [outcome.note],
    )


def in_fixed_order(incident: Incident, tools: Toolbox) -> RootCauseReport:
    if incident.symptom == "like_gap":  # there is only one order in that table
        return diagnose(incident, tools)
    return fixed.diagnose(Casebook(incident, tools), tools.budget.left())


# None of them uses a model. "search" is what the comparison in docs/execution/T1.0b.md came out for.
STRATEGIES: dict[str, Strategy] = {
    "fixed": in_fixed_order,
    "rules": diagnose,
    "search": lambda incident, tools: diagnose(incident, tools, search),
}
