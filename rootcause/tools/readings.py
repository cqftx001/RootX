"""What was read earlier, by a recording or by the running agent itself, and how to answer from it."""

from collections.abc import Iterable, Sequence
from datetime import datetime, timedelta

from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import models as m
from rootcause.tools.digests import between
from rootcause.tools.errors import ToolFailure
from rootcause.tools.registry import TOOLS
from rootcause.tools.toolbox import Observation


def later(reading: SnapshotReading) -> tuple[datetime, datetime]:
    return reading.observed_at, reading.available_at


def latest(
    tool: str, readings: Iterable[SnapshotReading], at: datetime, max_age: float | None = None
) -> SnapshotReading:
    """The newest reading at or before ``at``. A nearer one after it is the future."""
    past = [r for r in readings if r.observed_at <= at]
    if not past:
        raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "there is no reading of this up to that time")
    found = max(reversed(past), key=later)  # of equal ones, the one recorded last
    if at - found.observed_at > timedelta(seconds=max_age or TOOLS[tool].ttl_seconds):
        raise ToolFailure(ErrorCode.STALE_DATA, "the last reading of this is too old")
    if found.error is not None:
        raise ToolFailure(found.error, found.message or "failed", no_data=found.no_data)
    return found


def statements(
    readings: Sequence[SnapshotReading], window: TimeWindow, limit: int, max_age: float | None = None
) -> Observation:
    """What ran in the window: MySQL itself only knows the totals of the moment."""
    tool = "mysql_top_digests"
    end, start = (latest(tool, readings, at, max_age) for at in (window.end, window.start))
    if start.observed_at == end.observed_at:
        raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "the window lies between two readings")
    rows = between(m.DigestList.model_validate(start.data), m.DigestList.model_validate(end.data))
    known = sorted((r for r in rows.values() if r is not None), key=lambda r: -r.total_ms)
    unknown = [digest for digest, row in rows.items() if row is None]
    covers = TimeWindow(start=start.observed_at, end=end.observed_at)
    data = m.DigestList(digests=known[:limit], unknown=unknown, covers=covers)
    return Observation(data, end.observed_at, end.available_at, end.complete)
