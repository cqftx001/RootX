"""A report as text for a person. Everything in it comes from the report and its evidence."""

from collections.abc import Iterable, Mapping

from rootcause.contracts.diagnosis import LogPattern, RootCauseReport, SlowQuery, TimelineEvent
from rootcause.contracts.evidence import Evidence
from rootcause.diagnosis.report import REFUTED

VERDICTS = {"fault": "故障", "normal": "正常", "observing": "仍在观察", "unknown": "判定不了"}
CONFIDENCE = {"high": "高", "medium": "中", "low": "低"}


RELATION = {
    "before": "在异常开始之前，是否有关需要人工判断",
    "after": "晚于最早看到的异常",
    "unclear": "和异常开始的先后分不清",
}


def _told(event: TimelineEvent, cleared: bool = False) -> str:
    when = f"{event.at:%H:%M:%S}"
    if event.after:
        when = f"{event.after:%H:%M:%S} 到 {when} 之间"
    elif event.open_start:
        when = f"最晚 {when}"
    what = f"变更 {event.subject}，{event.description}" if event.kind == "change" else event.description
    if event.kind == "anomaly":
        what += f"（{event.subject}）" + (f"，至少持续到 {event.until:%H:%M:%S}" if event.until else "")
    if cleared:
        return f"{when} {what}（已排除，见下）"
    return f"{when} {what}" + (f"（{RELATION[event.relation]}）" if event.relation else "")


def _cleared(event: TimelineEvent, report: RootCauseReport) -> bool:
    """A restart that the report rejects as the cause. Only then does the rejection cite the change log, and
    it is about all restarts in there."""
    about = (r for r in report.ruled_out if r.target == event.subject)
    is_restart = event.kind == "change" and event.description.startswith("restart")
    return is_restart and any(set(event.evidence_ids) <= set(r.evidence_ids) for r in about)


def _explained(query: SlowQuery, evidence: Mapping[str, Evidence]) -> list[str]:
    grew = f"每次执行扫描的行数从 {query.rows_before:,.0f} 增加到 {query.rows_during:,.0f}"
    slowed = f"平均耗时从 {query.ms_before:.2f} 毫秒增加到 {query.ms_during:.2f} 毫秒"
    lines = [f"  - {query.statement}", f"    {grew}，{slowed}，期间执行 {query.executions} 次"]
    costs = [evidence[i].window for i in query.evidence_ids if evidence[i].kind == "slow_query"]
    spans = [f"{w.start:%H:%M:%S} 到 {w.end:%H:%M:%S}" for w in sorted(costs, key=lambda w: w.start)]
    lines.append(f"    比较的时段：{'，'.join(spans)}")
    columns = f"{query.table}（{'，'.join(query.lookup_columns)}）"
    if query.lacks_index:
        lines.append(f"    没有索引能直接找到这些行，缺少的索引：{columns}")
    elif query.lacks_index is False:
        lines.append(f"    {query.table} 已有能用上查询条件的索引，但没有判断它是否足够好")
    else:
        lines.append("    不知道它是否缺少索引")
    return lines


def _logged(found: LogPattern) -> list[str]:
    what = f"{found.level} {found.logger.rpartition('.')[2]}：{found.pattern}"
    if found.exception:
        what += f"（{found.exception}）"
    count = f"事故前 {found.before} 条，事故期间{'至少' if found.at_least else ''} {found.during} 条"
    first = f"{'取到的行里' if found.at_least else ''}最早看到 {found.first_at:%H:%M:%S}"
    return [f"  - [{found.service}] {what}", f"    {count}，{first}"]


def as_text(report: RootCauseReport, evidence: Mapping[str, Evidence]) -> str:
    def cited(ids: Iterable[str]) -> list[str]:
        known = sorted((evidence[i] for i in dict.fromkeys(ids)), key=lambda e: e.observed_at)
        return [f"  - {e.observed_at:%H:%M:%S} [{e.source_id}] {e.summary}" for e in known]

    lines = [f"结论：{VERDICTS[report.verdict]}", report.finding]
    if report.unknown_reason and report.unknown_reason != report.finding:
        lines.append(f"原因：{report.unknown_reason}")
    for reason in report.escalation_reasons:
        if reason.note != report.unknown_reason:
            lines.append(f"规则没有定论，继续搜索的原因：{reason.note}")
    if report.recheck_at:
        lines.append(f"复查时间：{report.recheck_at:%Y-%m-%d %H:%M:%S} UTC")
    for claim in report.root_causes:
        lines += ["", f"根因：{claim.type}（{claim.target}），置信度{CONFIDENCE[claim.confidence]}"]
        if claim.explanation != report.finding:
            lines.append(f"  {claim.explanation}")
        lines += cited(claim.evidence_ids)
    told = {i for claim in report.root_causes for i in claim.evidence_ids}
    if rest := [i for i in report.finding_evidence_ids if i not in told]:
        lines += ["", "其他依据：" if told else "依据：", *cited(rest)]
    if report.timeline:
        lines += [
            "",
            "经过：",
            *(f"  - {_told(event, _cleared(event, report))}" for event in report.timeline),
        ]
    if report.slow_queries:
        lines += [
            "",
            "变慢的查询：",
            *(line for query in report.slow_queries for line in _explained(query, evidence)),
        ]
    if report.log_patterns:
        lines += [
            "",
            "日志里新出现或明显增多的告警（只供参考，不是得出结论的依据）：",
            *(line for found in report.log_patterns for line in _logged(found)),
        ]
        if report.omitted_log_patterns:
            lines.append(f"  - 另有 {report.omitted_log_patterns} 种没有列出")
    if report.ruled_out:
        lines += ["", "已排除："]
        shown = {*told, *report.finding_evidence_ids}
        for gone in report.ruled_out:
            lines.append(f"  - {gone.reason.removeprefix(REFUTED)}（{gone.type}：{gone.target}）")
            lines += [f"  {line}" for line in cited(i for i in gone.evidence_ids if i not in shown)]
            shown |= {*gone.evidence_ids}
    if report.candidates:
        lines += ["", f"仍有可能：{'、'.join(report.candidates)}"]
    if report.unknowns:
        lines += ["", "不知道的：", *(f"  - {text}" for text in report.unknowns)]
    lines += ["", f"影响：{report.impact.summary}"]
    cost = report.cost
    lines.append(f"代价：{cost.calls} 次查询（重型 {cost.heavy_calls} 次），{cost.elapsed_ms / 1000:.1f} 秒")
    return "\n".join(lines)
