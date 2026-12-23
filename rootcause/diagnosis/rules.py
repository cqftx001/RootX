"""The rule table for a missing video, and the decision that the rules are not enough."""

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import facts as f
from rootcause.diagnosis import report
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.checks import CHECKS, Check, delivery
from rootcause.diagnosis.table import RULES
from rootcause.diagnosis.verify import judge_named, verify

STEPS = [(step, [judge_named(name, f) for name in step.when]) for step in RULES.feed_missing.steps]


CONSUMED = "作品的分发消息已经不在队列里，收件箱里却没有它，原因不在分发的快慢，可能是处理失败进了死信队列"


def _longest() -> Budget:
    """What the table asks at most, after the look at the video."""
    asked: list[Check] = []
    paths = []
    for step, _ in STEPS:
        asked += [CHECKS[name] for name in step.ask]
        paths.append([*asked, *(CHECKS[name] for name in step.then)])
    return Budget(
        calls=max(sum(check.calls for check in path) for path in paths),
        heavy_calls=max(sum(check.heavy for check in path) for path in paths),
        tokens=0,
        wall_ms=0,
    )


LONGEST = _longest()


def diagnose(case: Casebook, limit: Budget) -> RootCauseReport | EscalationReason:
    """Follows one step of the table. If evidence refutes it, there is no next one: that is for whoever comes
    next."""
    if known := business(case, limit):
        return known

    left = case.tools.budget.left()
    if left.calls < LONGEST.calls or left.heavy_calls < LONGEST.heavy_calls:
        return EscalationReason(
            kind="budget_insufficient",
            budget_left=left,
            note=f"规则清单最多需要 {LONGEST.calls} 次查询，其中重型 {LONGEST.heavy_calls} 次，剩余预算不够",
        )

    for step, conditions in STEPS:
        for name in step.ask:
            CHECKS[name].run(case)
        if f.still_queued(case).holds is False:
            return report.stuck(case, CONSUMED)
        if all(judge(case).holds for judge in conditions):
            for name in step.then:
                CHECKS[name].run(case)
            return _settle(case, limit, step.cause)
    return report.stuck(case, "发布和消费速率不符合任何规则")


def business(case: Casebook, limit: Budget) -> RootCauseReport | EscalationReason | None:
    """What the state of the video, its author and the viewer say by themselves. None: the video is late."""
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
    if late.holds:
        return None
    for step, conditions in STEPS:
        if not (step.ask or step.then) and all(judge(case).holds for judge in conditions):
            return _settle(case, limit, step.cause)
    return report.stuck(case, "业务状态不符合任何规则")


def _settle(case: Casebook, limit: Budget, kind: str) -> RootCauseReport | EscalationReason:
    found = verify(kind, case)
    if found.status == "confirmed" and found.confidence == "high":
        if f.waits_in_outbox(case).holds:  # so the fan-out has no part in it, whatever state it is in
            return report.conclude(case, limit, [kind])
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
    return report.stuck(case, f"{kind} 缺少证据：{', '.join(found.unknown) or '条件不成立'}")
