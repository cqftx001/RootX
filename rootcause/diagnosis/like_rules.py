"""The rule table for a like that is missing from the user's list."""

from rootcause.contracts.base import Budget
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import likes, report
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.verify import LIKE_HYPOTHESES, verify

# Every question there is on this path, so nothing is left to search for when the rules do not know.
CHECKS = (likes.ask_waiting, likes.ask_group, likes.ask_worker, likes.ask_backlog)
LONGEST = len(CHECKS) + 1  # the group is asked about twice if Kafka does not answer


def diagnose(case: Casebook, limit: Budget) -> RootCauseReport | EscalationReason:
    likes.look(case)
    out, unstored, agrees = likes.video_is_out(case), likes.unstored(case), likes.agrees(case)
    if not out.holds:
        return report.stuck(case, "作品不可见，或者查不到它的状态")
    if unstored.holds is None:
        return report.stuck(case, "不知道这条点赞是否存在")
    if unstored.holds is False:
        if agrees.holds:
            return report.write(
                case,
                limit,
                verdict="normal",
                finding="点赞已经落库，已加载的 Redis 分片、MySQL 和计数一致"
                if case.incident.subject.viewer_id
                else "这个作品的点赞在已加载的分片、MySQL 和计数里一致",
                evidence_ids=(*out.evidence_ids, *agrees.evidence_ids),
            )
        return report.stuck(case, "没有发现缺失的点赞，但这个作品的点赞关系、分片或计数不一致")

    if not likes.seen_lately(case).holds:
        return report.stuck(case, "点赞的读数太旧，不知道它现在是否已经落库")

    left = case.tools.budget.left()
    if left.calls < LONGEST:
        return EscalationReason(
            kind="budget_insufficient",
            budget_left=left,
            note=f"规则清单最多需要 {LONGEST} 次查询，剩余预算不够",
        )
    for ask in CHECKS:
        ask(case)
    verdicts = {kind: verify(kind, case) for kind in LIKE_HYPOTHESES}
    if causes := [kind for kind, verdict in verdicts.items() if verdict.status == "confirmed"]:
        both = ["两个故障同时存在，查不出投诉的点赞卡在哪一处"] if len(causes) > 1 else []
        return report.conclude(case, limit, causes, notes=both)
    still = [kind for kind, verdict in verdicts.items() if verdict.status == "open"]
    return _wait(case, limit) or report.stuck(case, "点赞没有落库，但证据不符合任何规则", still)


def _wait(case: Casebook, limit: Budget) -> RootCauseReport | None:
    """Harmless as far as anybody can tell: nothing that delays a like has been there for long."""
    overdue = (likes.waiting_too_long(case), likes.backlog_stays(case), likes.worker_stays_down(case))
    gone = likes.writer_gone(case)  # alone it may be a restart; with likes in the queue it would show there
    if (
        gone.holds is None
        or any(fact.holds is not False for fact in overdue)
        or not likes.seen_lately(case).holds
    ):
        return None
    facts = (likes.unstored(case), *overdue, gone)
    return report.write(
        case,
        limit,
        verdict="observing",
        finding="点赞已写入 Redis，还没有落库；没有发现已经持续一段时间的异常，可能只是仍在路上",
        evidence_ids=dict.fromkeys([*(i for fact in facts for i in fact.evidence_ids), *report.lost(case)]),
        recheck_at=likes.recheck_at(case),
        unknowns=[f"数据源 {source} 不可用" for source in case.down],
    )
