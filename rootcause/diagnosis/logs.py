"""Which warnings and errors are new or many more than before (K9 of the plan). They are shown to a person
once the conclusion stands and decide nothing: a line in a log is what a service says about itself, and one
that is missing may never have been collected."""

from collections import Counter
from collections.abc import Iterable
from datetime import datetime

from rootcause.contracts.base import ErrorCode
from rootcause.contracts.diagnosis import LogPattern
from rootcause.diagnosis.casebook import Casebook, Reading, windows
from rootcause.diagnosis.table import RULES
from rootcause.resources import INVENTORY
from rootcause.tools import models as m

TOOL = "loki_query_range"
SERVICES = sorted(INVENTORY.services)
TOLD = 5  # the rest is only counted

type Pattern = tuple[str, str, str, str | None]


def gather(case: Casebook) -> None:
    for service in SERVICES:
        for window in reversed(windows(case.incident)):  # first the one that matters
            if case.tools.budget.left().calls == 0 or case.missing(TOOL):
                return
            if case.ask(TOOL, service=service, window=window).data is None:
                break  # there is nothing to compare


def notable(case: Casebook) -> list[LogPattern]:
    """Errors first, then the most frequent."""
    found = [pattern for service in SERVICES for pattern in _of(case, service)]
    return sorted(found, key=lambda p: (p.level != "ERROR", -p.during, p.service, p.logger, p.pattern))


def _of(case: Casebook, service: str) -> Iterable[LogPattern]:
    before, during = _both(case, service)
    # If not everything of before is known, a pattern may only seem to be new.
    if not before or not during or not _whole(case, before):
        return
    usual, now = _counts(before.data), _counts(during.data)
    spans = [(w.end - w.start).total_seconds() for w in windows(case.incident)]
    for pattern, count in now.items():
        if count / spans[1] < RULES.limits.multiplied * usual[pattern] / spans[0]:
            continue
        level, logger, text, exception = pattern
        yield LogPattern(
            service=service,
            level=level,
            logger=logger,
            pattern=text,
            exception=exception,
            before=usual[pattern],
            during=count,
            at_least=not _whole(case, during),
            first_at=_first(during.data, pattern),
            evidence_ids=[*before.evidence_ids, *during.evidence_ids],
        )


def _both(case: Casebook, service: str) -> tuple[Reading | None, Reading | None]:
    before, during = (case.look(TOOL, service=service, window=w) for w in windows(case.incident))
    return before, during


def _whole(case: Casebook, reading: Reading) -> bool:
    return all(case.tools.evidence[i].complete for i in reading.evidence_ids)


def _key(line: m.LogLine) -> Pattern:
    return line.level, line.logger, line.pattern, line.exception


def _counts(data: m.LogLines) -> Counter[Pattern]:
    return Counter(map(_key, data.lines))


def _first(data: m.LogLines, pattern: Pattern) -> datetime:
    return min(line.at for line in data.lines if _key(line) == pattern)


def untold(case: Casebook) -> list[str]:
    """What nobody can tell from the logs. Says nothing: both windows of all services were compared."""
    if case.missing(TOOL) and not any(all(_both(case, service)) for service in SERVICES):
        return ["日志库 loki 不可用，没有核对日志"]
    unasked, absent, partial, cut, lost = [], [], [], [], []
    failed = {r.args.service for r in _asked(case) if r.error not in (None, ErrorCode.BUDGET_EXCEEDED)}
    for service in SERVICES:
        before, during = _both(case, service)
        if before and during:
            partial += [] if _whole(case, before) else [service]
            cut += [] if _whole(case, during) else [service]
        elif case.missing(TOOL):
            lost.append(service)
        elif service in failed:
            absent.append(service)
        else:
            unasked.append(service)
    texts = (
        (unasked, "查询次数或时间用完，没有核对 {} 的日志"),
        (lost, "日志库 loki 中途不可用，没有核对 {} 的日志"),
        (absent, "没有查到 {} 在事故前后两段的日志"),
        (partial, "{} 事故前的日志没有取全，不知道哪些告警是新出现的"),
        (cut, "{} 事故期间的日志没有取全，可能还有没列出的告警"),
    )
    return [text.format("、".join(names)) for names, text in texts if names]


def lost(case: Casebook) -> list[str]:
    """Evidence that the store itself did not answer."""
    return list(case.down["loki"].evidence_ids) if case.missing(TOOL) else []


def _asked(case: Casebook) -> list[Reading]:
    return [reading for reading in case.readings if reading.tool == TOOL]
