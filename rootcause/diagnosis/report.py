"""Builds the report. Verdict, causes and evidence come from ``verify``, and the text from templates: nobody
has checked what a model writes."""

from collections.abc import Iterable
from typing import Any, Literal

from rootcause.contracts.base import Budget, ErrorCode
from rootcause.contracts.diagnosis import EscalationReason, RootCauseReport
from rootcause.diagnosis import facts, logs, queries, spread, timeline
from rootcause.diagnosis.casebook import Casebook
from rootcause.diagnosis.verify import hypotheses, verify
from rootcause.tools.registry import TOOLS

# By symptom: the business path of the plan, and what the user has to live with.
PATHS = {
    "feed_missing": ("B1", "投诉人的关注流缺少一条已发布的作品"),
    "like_gap": ("B2", "投诉人的点赞没有出现在「我的喜欢」里"),
}


EXTRA_MS = 5000  # for all that is asked after the conclusion
REFUTED = "被证据推翻："
STOPPED = "kafka.consumer_down"


def write(
    case: Casebook,
    limit: Budget,
    *,
    verdict: Literal["normal", "observing", "unknown"],
    finding: str,
    evidence_ids: Iterable[str],
    **parts: Any,
) -> RootCauseReport:
    unknowns = [*parts.pop("unknowns", []), *_look_back(case)]
    return RootCauseReport.model_validate(
        _common(case, limit, None, 0, "rules", verdict == "normal")
        | {"verdict": verdict, "finding": finding, "finding_evidence_ids": _with_lost(evidence_ids, case)}
        | {"unknowns": unknowns}
        | parts
    )


def _look_back(case: Casebook, stopped: bool = False) -> list[str]:
    """The conclusion stands. What is asked from here on only shows how it came about. The report must not be
    late for it, so it gets little time. ``stopped``: the worker is the cause, or one of them."""
    left = case.tools.budget.left().wall_ms
    with case.tools.budget.at_most(min(EXTRA_MS, left // 2)):
        timeline.gather(case)
        queries.gather(case)
        facts.ask_restarts(case)
        if stopped:
            spread.gather(case)
        logs.gather(case)
    known = case.look("change_log", minutes=60)
    gaps = timeline.omission(case) if known else ["没有查到变更记录，不知道故障前后改过什么"]
    if case.incident.symptom == "feed_missing":  # nobody looks for slow queries when a like is missing
        gaps += queries.untold(case)
    gaps += logs.untold(case)
    if stopped:
        other, queue = spread.OTHERS[case.incident.symptom], spread.queue(case)
        if queue is None:
            gaps.append(f"没有查到{other.text}在 worker 停止前后的情况，不知道那里是否也受影响")
        elif queue.broken_before:
            gaps.append(f"{other.text}的消费组在 worker 停止之前就没有成员，原因不清楚")
        elif queue.suffers and queue.mostly_older:
            gaps.append(f"worker 停止之前，{other.text}已经有 {queue.already:.0f} 条在等，原因不清楚")
        elif queue.unclear:
            gaps.append(
                f"{other.text}也有积压，但没有看到它在 worker 停止之后继续增加，不知道是不是同一个原因"
            )
    return gaps


def conclude(
    case: Casebook,
    limit: Budget,
    causes: Iterable[str],
    *,
    route: Literal["rules", "search", "model"] = "rules",
    reason: EscalationReason | None = None,
    tokens: int = 0,
    notes: Iterable[str] = (),
) -> RootCauseReport:
    """A fault if one of the proposed causes is confirmed, otherwise what is still open."""
    known = hypotheses(case)
    verdicts = {kind: verify(kind, case) for kind in known}
    confirmed = [kind for kind in dict.fromkeys(causes) if verdicts[kind].status == "confirmed"]
    rejected = [
        {
            "hyp_id": kind,
            "type": kind,
            "target": known[kind].target,
            "reason": f"{REFUTED}{known[kind].title}",
            "evidence_ids": list(verdict.evidence_ids),
        }
        for kind, verdict in verdicts.items()
        if verdict.status == "refuted"
    ]
    gaps = [f"数据源 {source} 不可用" for source in case.down]
    still = [kind for kind, v in verdicts.items() if v.status != "refuted" and kind not in confirmed]
    told = [
        f"{kind} 已通过核验（置信度 {verdicts[kind].confidence}），但没有被提名为根因，"
        f"依据：{', '.join(verdicts[kind].evidence_ids)}"
        if verdicts[kind].status == "confirmed"
        else f"{kind} 待确认：{', '.join(verdicts[kind].unknown) or '证据不足'}"
        for kind in still
    ]
    without = lost(case)
    spent = None if confirmed else _unasked(case)
    if spent and reason and spent not in reason.note:
        gaps.append(spent)
    gaps += _look_back(case, STOPPED in confirmed)
    for entry in rejected:
        if entry["type"] == STOPPED and (restarts := facts.harmless_restarts(case)):
            times, ids = restarts
            when = "、".join(f"{at:%H:%M:%S}" for at in times)
            usual = case.incident.baseline
            compared = f"{usual.start:%H:%M:%S} 到 {usual.end:%H:%M:%S}"
            entry["reason"] += (
                f"；{when} 的 worker 重启也不是原因：它之后、事故窗口之前的对照时段（{compared}）里，"
                f"消费跟得上发布，积压不到 {facts.BACKLOG_SECONDS} 秒的发布量；事故窗口里消费没有变慢"
            )
            entry["evidence_ids"] = list(dict.fromkeys([*entry["evidence_ids"], *ids]))
    without = _with_lost(without, case)
    common = _common(case, limit, reason, tokens, route) | {"ruled_out": rejected}
    if not confirmed:
        unnamed = [kind for kind in still if verdicts[kind].status == "confirmed"]
        return RootCauseReport.model_validate(
            common
            | {
                "verdict": "unknown",
                "finding": f"{'、'.join(unnamed)} 已通过核验，但没有被提名，因此不下结论"
                if unnamed
                else "现有证据不足以确认根因",
                "finding_evidence_ids": list(
                    dict.fromkeys([*(i for kind in unnamed for i in verdicts[kind].evidence_ids), *without])
                ),
                "candidates": still,
                "unknown_reason": reason.note if reason else spent or "没有根因通过核验",
                "unknowns": gaps + told or ["没有剩余的候选原因"],
            }
        )
    claims = [
        {
            "type": kind,
            "target": known[kind].target,
            "confidence": verdicts[kind].confidence,
            "evidence_ids": list(verdicts[kind].evidence_ids),
            "explanation": known[kind].title,
        }
        for kind in confirmed
    ]
    ids = dict.fromkeys(i for kind in confirmed for i in verdicts[kind].evidence_ids) | dict.fromkeys(without)
    common["impact"] = common["impact"] | {"affected": [common["business_path"]]}
    if STOPPED in confirmed:
        _attribute(case, common["impact"], next(claim for claim in claims if claim["type"] == STOPPED))
    return RootCauseReport.model_validate(
        common
        | {
            "verdict": "fault",
            "finding": "；".join(known[kind].title for kind in confirmed),
            "finding_evidence_ids": list(ids),
            "root_causes": claims,
            "candidates": still,
            "unknowns": [*gaps, *told, *notes, *timeline.unexplained(case, confirmed)],
        }
    )


def _attribute(case: Casebook, impact: dict[str, Any], claim: dict[str, Any]) -> None:
    """What waits on the other path is a symptom of the same cause, not a second one."""
    other, queue = spread.OTHERS[case.incident.symptom], spread.queue(case)
    if queue is None or not queue.suffers:
        return
    grew = f"从 {queue.waiting[0]:.0f} 条增加到 {queue.waiting[1]:.0f} 条"
    claim["explanation"] += f"；它也负责{other.text}，停止之后，那里等待处理的{other.unit}{grew}"
    claim["evidence_ids"] = list(dict.fromkeys([*claim["evidence_ids"], *queue.evidence_ids]))
    impact["affected"].append(other.path)
    impact["summary"] += f"；{other.text}同时受影响，是同一个根因"


def stuck(case: Casebook, note: str, candidates: Iterable[str] = ()) -> EscalationReason:
    """The rules do not know. Says whether that is because they could not ask, or for lack of data."""
    gaps = case.gaps()
    sources = sorted({TOOLS[reading.tool].source for reading in gaps})
    missing = f"；缺少数据：{', '.join(sources)}" if sources else ""
    known = {
        "candidates": list(candidates),
        "evidence_ids": [i for reading in gaps for i in reading.evidence_ids],
        "missing_sources": sources,
    }
    if spent := _unasked(case):
        left = case.tools.budget.left()
        return EscalationReason(kind="budget_insufficient", budget_left=left, note=spent + missing, **known)
    return EscalationReason(kind="missing_data" if gaps else "no_rule", note=note + missing, **known)


def _unasked(case: Casebook) -> str | None:
    """What was used up, if a question could not be asked for that."""
    if all(reading.error is not ErrorCode.BUDGET_EXCEEDED for reading in case.readings):
        return None
    left = case.tools.budget.left()
    gone = "时间" if not left.wall_ms else "次数" if not left.calls else "重型查询的次数"
    return f"{gone}已经用完，有的查询没有做，所以不知道原因"


def _with_lost(ids: Iterable[str], case: Casebook) -> list[str]:
    """The logs are only asked for after the conclusion, so that they were out of reach is added here."""
    return list(dict.fromkeys([*ids, *logs.lost(case)]))


def lost(case: Casebook) -> list[str]:
    """Evidence of the questions that got no answer."""
    return [i for reading in case.readings if reading.data is None for i in reading.evidence_ids]


def _common(
    case: Casebook,
    limit: Budget,
    reason: EscalationReason | None,
    tokens: int,
    route: str,
    normal: bool = False,
) -> dict[str, Any]:
    left = case.tools.budget.left()
    path, impact = PATHS[case.incident.symptom]
    if case.incident.symptom == "like_gap" and case.incident.subject.viewer_id is None:
        impact = "这个作品的点赞数据可能不一致"
    lines = logs.notable(case)
    return {
        "incident_id": case.incident.incident_id,
        "route": route,
        "escalation_reasons": [reason] if reason else [],
        "business_path": path,
        "impact": {"summary": impact},
        "timeline": timeline.events(case, normal),
        "omitted_changes": timeline.omitted(case),
        "slow_queries": queries.slow(case),
        "log_patterns": lines[: logs.TOLD],
        "omitted_log_patterns": len(lines[logs.TOLD :]),
        "cost": {
            "calls": limit.calls - left.calls,
            "heavy_calls": limit.heavy_calls - left.heavy_calls,
            "tokens": tokens,
            "elapsed_ms": limit.wall_ms - left.wall_ms,
        },
    }
