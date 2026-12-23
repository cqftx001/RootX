"""The rule table for a missing video, and the decision that the rules are not enough."""

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import facts as f
from rootcause.diagnosis import report
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.checks import CHECKS, delivery
from rootcause.diagnosis.verify import verify
from rootcause.tools.registry import TOOLS

# What the branches below ask at most, after the look at the video: that of the missing index.
_BRANCH = ("consumer_group", "arrivals", "consumption", "statements", "indexes", "follower_plan")
LONGEST = Budget(
    calls=sum(CHECKS[name].calls for name in _BRANCH),
    heavy_calls=sum(CHECKS[name].heavy for name in _BRANCH),
    tokens=0,
    wall_ms=0,
)


def diagnose(case: Casebook, limit: Budget) -> RootCauseReport | EscalationReason:
    """Follows one branch. A branch that evidence refutes has no successor: that is for whoever comes next."""
    delivery(case)
    pulled = f.served_by_pull(case)
    if pulled.holds:
        return report.write(
            case,
            limit,
            verdict="normal",
            finding="作者是 PULL 模式，作品在作者的发件箱里，粉丝刷新时会拉取；收件箱里没有它是正常的",
            evidence_ids=pulled.evidence_ids,
        )
    late = f.undelivered(case)
    if late.holds is False:
        if recheck := f.due_at(case):
            return report.write(
                case,
                limit,
                verdict="observing",
                finding="作品刚发布，仍在正常的分发时间内",
                evidence_ids=late.evidence_ids,
                recheck_at=recheck,
            )
        if f.not_in_inbox(case).holds is False:
            return report.write(
                case,
                limit,
                verdict="normal",
                finding="作品已经在粉丝的收件箱里",
                evidence_ids=late.evidence_ids,
            )
    if not late.holds:
        return _stuck(case, "业务状态不符合任何规则")

    left = case.tools.budget.left()
    if left.calls < LONGEST.calls or left.heavy_calls < LONGEST.heavy_calls:
        return EscalationReason(
            kind="budget_insufficient",
            budget_left=left,
            note=f"规则清单最多需要 {LONGEST.calls} 次查询，其中重型 {LONGEST.heavy_calls} 次，剩余预算不够",
        )

    CHECKS["consumer_group"].run(case)
    if f.consumer_gone(case).holds:
        CHECKS["worker_up"].run(case)
        return _settle(case, limit, "kafka.consumer_down")
    CHECKS["arrivals"].run(case)
    CHECKS["consumption"].run(case)
    rose = f.arrivals_rose(case)
    if rose.holds:
        CHECKS["backlog"].run(case)
        return _settle(case, limit, "traffic.surge")
    if rose.holds is False and f.consumption_fell(case).holds:
        for name in ("statements", "indexes", "follower_plan"):
            CHECKS[name].run(case)
        return _settle(case, limit, "mysql.missing_index")
    return _stuck(case, "发布和消费速率不符合任何规则")


def _settle(case: Casebook, limit: Budget, kind: str) -> RootCauseReport | EscalationReason:
    found = verify(kind, case)
    if found.status == "confirmed" and found.confidence == "high":
        # One cause is found. Whether it is the only one takes a look at the other component.
        CHECKS["indexes"].run(case)
        gone = f.index_missing(case)
        if gone.holds and kind != "mysql.missing_index":
            return EscalationReason(
                kind="multi_anomaly",
                candidates=[kind, "mysql.missing_index"],
                evidence_ids=[*found.evidence_ids, *gone.evidence_ids],
                note=f"规则确认了 {kind}，但数据库里还缺少查询粉丝的索引，可能不止一个根因",
            )
        return report.conclude(case, limit, [kind])
    if found.status == "refuted":
        return EscalationReason(
            kind="rule_refuted",
            candidates=[kind],
            evidence_ids=list(found.evidence_ids),
            note=f"规则选中 {kind}，但被证据推翻",
        )
    return _stuck(case, f"{kind} 缺少证据：{', '.join(found.unknown) or '条件不成立'}")


def _stuck(case: Casebook, note: str) -> EscalationReason:
    if gaps := case.gaps():
        sources = sorted({TOOLS[reading.tool].source for reading in gaps})
        return EscalationReason(
            kind="missing_data",
            evidence_ids=[i for reading in gaps for i in reading.evidence_ids],
            missing_sources=sources,
            note=f"{note}；缺少数据：{', '.join(sources)}",
        )
    return EscalationReason(kind="no_rule", note=note)
