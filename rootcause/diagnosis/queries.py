"""Which SQL statements became slow, and what index they lack (K2 and K3 of the plan). It is read from the
statistics of MySQL and the list of indexes: no statement is expected to be the slow one."""

import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from fractions import Fraction

from rootcause.contracts.diagnosis import SlowQuery
from rootcause.diagnosis.casebook import Casebook, Reading, windows
from rootcause.diagnosis.table import RULES
from rootcause.resources import INVENTORY
from rootcause.tools import models as m

LIMITS = RULES.limits


@dataclass(frozen=True)
class Lookup:
    """The columns by which a statement finds its rows."""

    table: str
    equal: tuple[str, ...]
    ranges: tuple[str, ...]
    order: tuple[str, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        """What an index made for it begins with. Of several ranges only one can use it, and the statement
        does not say which."""
        then = self.ranges or self.order
        if len(self.ranges) > 1:
            then = ()
        return self.equal + tuple(name for name in then if name not in self.equal)

    def led_by(self, columns: Collection[str]) -> bool:
        """Whether an index of these columns takes it to its rows. One on the column that it sorts by does
        not: MySQL would still read the rows of everybody else."""
        return next(iter(columns), None) in (self.equal or self.ranges or self.order[:1])

    def lacks(self, indexes: Mapping[str, Collection[str]]) -> bool | None:
        if any(self.led_by(columns) for columns in indexes.values()):
            return False
        return True if self.columns else None


_COLUMN = r"(?:`(\w+)`|(\w+))"
_SIMPLE = re.compile(
    r"SELECT (?P<read>(?:(?!\bSELECT\b|\bUNION\b).)+?) FROM `(?P<table>\w+)` WHERE (?P<where>.+?)"
    r"(?: ORDER BY (?P<order>.+?))?(?: LIMIT [?, ]+)?"
)
_EQUAL = re.compile(_COLUMN + r" (?:= \?|IN \(\.\.\.\))")
_RANGE = re.compile(_COLUMN + r" (?:<|<=|>|>=) \?")
_SORTED = re.compile(_COLUMN + r"(?: ASC| DESC)?")


def lookup(statement: str) -> Lookup | None:
    """Only for one table and conditions that all have to hold. None: not that simple, nothing is claimed."""
    found = _SIMPLE.fullmatch(statement)
    if not found:
        return None
    equal: list[str] = []
    ranges: list[str] = []
    for condition in found["where"].split(" AND "):
        if match := _EQUAL.fullmatch(condition):
            equal.append(_name(match))
        elif match := _RANGE.fullmatch(condition):
            ranges.append(_name(match))
        else:
            return None
    order = [_SORTED.fullmatch(part) for part in found["order"].split(" , ")] if found["order"] else []
    sorts = [_name(match) for match in order if match]
    if len(sorts) < len(order) or {name.lower() for name in sorts} & _aliases(found["read"]):
        return None
    return Lookup(found["table"], *(tuple(dict.fromkeys(names)) for names in (equal, ranges, sorts)))


def _aliases(read: str) -> set[str]:
    """What a statement may call something that it reads. Such a name need not be that of a column."""
    parts = [part.split() for part in read.split(" , ")]
    return {part[-1].strip("`").lower() for part in parts if len(part) > 1}


def _name(match: re.Match[str]) -> str:
    return match[1] or match[2].lower()  # MySQL prints a column that is also a keyword in capitals


class Cost:
    """Of one execution, on average."""

    def __init__(self, row: m.DigestStat) -> None:
        self.rows = Fraction(row.rows_examined, row.executions)  # exact, so that ten times is ten times
        self.ms = row.total_ms / row.executions


@dataclass(frozen=True)
class Change:
    before: Cost
    during: Cost

    @property
    def rows(self) -> Fraction:
        """How many times as many. Less than one row counts as one: three of them are no scan."""
        return self.during.rows / max(self.before.rows, 1)

    @property
    def degraded(self) -> bool:
        """More rows alone do no harm: a longer list of authors is read in the same time."""
        slower = self.during.ms > self.before.ms and self.during.ms >= LIMITS.slower * self.before.ms
        return self.rows >= LIMITS.degraded and slower


def statements(case: Casebook) -> tuple[Reading, Reading] | None:
    before, during = (case.look("mysql_top_digests", limit=20, window=w) for w in windows(case.incident))
    return (before, during) if before and during else None


def change(case: Casebook, digest_id: str) -> Change | None:
    """None: it did not run in both windows, or that is not known."""
    readings = statements(case)
    rows = [_running(reading).get(digest_id) for reading in readings] if readings else [None]
    known = [Cost(row) for row in rows if row]
    return Change(*known) if len(known) == 2 else None


def during(case: Casebook, reading: Reading | None) -> Reading | None:
    """What was read before the incident began says nothing about it."""
    start = case.incident.window.start
    seen = reading and all(case.tools.evidence[i].observed_at >= start for i in reading.evidence_ids)
    return reading if seen else None


def indexes_of(case: Casebook, table: str) -> Reading | None:
    return during(case, case.look("mysql_table_indexes", table=table))


def _running(reading: Reading) -> dict[str, m.DigestStat]:
    return {row.digest_id: row for row in reading.data.digests if row.executions}


def slow(case: Casebook) -> list[SlowQuery]:
    """Every statement that got much more expensive, the one that costs MySQL the most time first."""
    readings = statements(case)
    if not readings:
        return []
    found = [
        (row, changed)
        for row in _running(readings[1]).values()
        if (changed := change(case, row.digest_id)) and changed.degraded
    ]
    ids = [i for reading in readings for i in reading.evidence_ids]
    found.sort(key=lambda pair: (-pair[0].total_ms, pair[0].digest_id))
    return [_described(case, row, changed, ids) for row, changed in found]


def gather(case: Casebook) -> None:
    """Asks for the indexes of the tables that a slow statement reads, once the conclusion stands."""
    for query in slow(case):
        known = query.table in INVENTORY.tables and query.lacks_index is None
        if known and case.tools.budget.left().calls > 0 and not case.missing("mysql_table_indexes"):
            case.ask("mysql_table_indexes", table=query.table)


def untold(case: Casebook) -> list[str]:
    """What the list of slow statements leaves open. MySQL only tells of those that take the most time, so one
    may be missing before or during. Says nothing: all that were read were compared."""
    readings = statements(case)
    if not readings:
        if case.missing("mysql_top_digests"):  # that is said already
            return []
        return ["没有查到事故前后两段的 SQL 语句统计，不知道有没有查询变慢"]
    before, now = (reading.data for reading in readings)
    lost = {row.digest_id for row in now.digests if row.executions} - {
        row.digest_id for row in before.digests
    }
    if not (count := len(lost | {*now.unknown})):
        return []
    return [f"有 {count} 条 SQL 语句没有事故前后都能比较的读数，不知道它们是否变慢"]


def _described(case: Casebook, row: m.DigestStat, changed: Change, ids: Iterable[str]) -> SlowQuery:
    wanted = lookup(row.statement)
    indexes = indexes_of(case, wanted.table) if wanted and wanted.table in INVENTORY.tables else None
    return SlowQuery(
        digest_id=row.digest_id,
        statement=row.statement,
        table=wanted.table if wanted else None,
        lookup_columns=list(wanted.columns) if wanted else [],
        lacks_index=wanted.lacks(indexes.data.indexes) if wanted and indexes else None,
        executions=row.executions,
        rows_before=float(changed.before.rows),
        rows_during=float(changed.during.rows),
        ms_before=changed.before.ms,
        ms_during=changed.during.ms,
        evidence_ids=[*ids, *(indexes.evidence_ids if indexes else ())],
    )
