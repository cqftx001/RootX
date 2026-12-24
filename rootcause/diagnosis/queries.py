"""Which SQL statements became slow, and what index they lack (K2 and K3 of the plan). It is read from the
statistics of MySQL and the list of indexes: no statement is expected to be the slow one."""

import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass

from rootcause.contracts.diagnosis import SlowQuery
from rootcause.diagnosis.casebook import Casebook, Reading, windows
from rootcause.diagnosis.table import RULES
from rootcause.resources import INVENTORY
from rootcause.tools import models as m

LIMITS = RULES.limits


@dataclass(frozen=True)
class Lookup:
    """How a statement finds its rows: the columns it compares for equality, then the one it reads on from or
    sorts by."""

    table: str
    equal: tuple[str, ...]
    then: tuple[str, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        """What an index made for it begins with."""
        return self.equal + tuple(name for name in self.then if name not in self.equal)

    def led_by(self, columns: Collection[str]) -> bool:
        """Whether an index of these columns takes it to its rows. One on the column that it sorts by does
        not: MySQL would still read the rows of everybody else."""
        return next(iter(columns), None) in (self.equal or self.then[:1])

    def served(self, indexes: Mapping[str, Collection[str]]) -> bool:
        return any(self.led_by(columns) for columns in indexes.values())


_COLUMN = r"(?:`(\w+)`|(\w+))"
_SIMPLE = re.compile(
    r"SELECT (?:(?!\bSELECT\b|\bUNION\b).)+? FROM `(?P<table>\w+)` WHERE (?P<where>.+?)"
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
    if not all(order):
        return None
    then = ranges[:1] or [_name(match) for match in order if match]
    return Lookup(found["table"], tuple(dict.fromkeys(equal)), tuple(then))


def _name(match: re.Match[str]) -> str:
    return match[1] or match[2].lower()  # MySQL prints a column that is also a keyword in capitals


@dataclass(frozen=True)
class Cost:
    """Of one execution, on average."""

    rows: float
    ms: float

    @classmethod
    def of(cls, row: m.DigestStat) -> "Cost":
        return cls(row.rows_examined / row.executions, row.total_ms / row.executions)


@dataclass(frozen=True)
class Change:
    before: Cost
    during: Cost

    @property
    def rows(self) -> float:
        """How many times as many. Less than one row counts as one: three of them are no scan."""
        return self.during.rows / max(self.before.rows, 1)

    @property
    def degraded(self) -> bool:
        """More rows alone do no harm: a longer list of authors is read in the same time."""
        return self.rows >= LIMITS.degraded and self.during.ms >= LIMITS.slower * self.before.ms


def statements(case: Casebook) -> tuple[Reading, Reading] | None:
    before, during = (case.look("mysql_top_digests", limit=20, window=w) for w in windows(case.incident))
    return (before, during) if before and during else None


def change(case: Casebook, digest_id: str) -> Change | None:
    """None: it did not run in both windows, or that is not known."""
    readings = statements(case)
    rows = [_running(reading).get(digest_id) for reading in readings] if readings else [None]
    known = [Cost.of(row) for row in rows if row]
    return Change(*known) if len(known) == 2 else None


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
    """MySQL only tells of the statements that take the most time, so one may be missing before or during."""
    readings = statements(case)
    if not readings:
        return []
    before, during = (reading.data for reading in readings)
    lost = {row.digest_id for row in during.digests if row.executions} - {r.digest_id for r in before.digests}
    if not (count := len(lost | {*during.unknown})):
        return []
    return [f"有 {count} 条 SQL 语句没有事故前后都能比较的读数，不知道它们是否变慢"]


def _described(case: Casebook, row: m.DigestStat, changed: Change, ids: Iterable[str]) -> SlowQuery:
    wanted = lookup(row.statement)
    known = wanted and wanted.table in INVENTORY.tables
    indexes = case.look("mysql_table_indexes", table=wanted.table) if wanted and known else None
    return SlowQuery(
        digest_id=row.digest_id,
        statement=row.statement,
        table=wanted.table if wanted else None,
        lookup_columns=list(wanted.columns) if wanted else [],
        lacks_index=not wanted.served(indexes.data.indexes) if wanted and indexes else None,
        executions=row.executions,
        rows_before=changed.before.rows,
        rows_during=changed.during.rows,
        ms_before=changed.before.ms,
        ms_during=changed.during.ms,
        evidence_ids=[*ids, *(indexes.evidence_ids if indexes else ())],
    )
