"""Answers tool calls from a recording, as they would have been answered at the cutoff.

There is no way from here to a live source: a question the recording cannot answer fails.
"""

from collections.abc import Collection, Iterable
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import models as m
from rootcause.tools.digests import between
from rootcause.tools.errors import ToolFailure
from rootcause.tools.registry import TOOLS
from rootcause.tools.snapshot import Snapshot
from rootcause.tools.toolbox import Observation

SERIES_GRID = 5  # seconds; metrics are recorded at multiples of this, which is also the scrape interval


def on_grid(at: datetime) -> datetime:
    """The recorded instant that was current at this time: the last one, never the nearest."""
    return datetime.fromtimestamp(at.timestamp() // SERIES_GRID * SERIES_GRID, UTC)


def _later(reading: SnapshotReading) -> tuple[datetime, datetime]:
    return reading.observed_at, reading.available_at


class ReplayBackend:
    source: Literal["replay"] = "replay"

    def __init__(
        self, snapshot: Snapshot, *, as_of: datetime | None = None, unavailable: Collection[str] = ()
    ) -> None:
        """``as_of`` may move the cutoff back, never forward. ``unavailable`` names sources that are down in
        this replay, such as ``prometheus``; the recording itself stays as it is."""
        cutoff = as_of or snapshot.manifest.as_of
        if cutoff > snapshot.manifest.as_of:
            raise ValueError("the recording ends before this cutoff")
        known = {source for spec in TOOLS.values() for source in spec.source.split("+")}
        if unknown := set(unavailable) - known:
            raise ValueError(f"unknown sources: {', '.join(sorted(unknown))}")
        self.snapshot_id = snapshot.manifest.snapshot_id
        self._as_of = cutoff
        self._unavailable = frozenset(unavailable)
        # What came later is dropped here, so that no query below can reach it.
        self._readings: dict[str, list[SnapshotReading]] = {}
        for reading in snapshot.readings:
            if reading.observed_at <= cutoff and reading.available_at <= cutoff:
                self._readings.setdefault(reading.tool, []).append(reading)

    def now(self) -> datetime:
        return self._as_of

    def run(self, tool: str, args: Any, timeout: float) -> Observation:
        if down := self._unavailable.intersection(TOOLS[tool].source.split("+")):
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, f"{min(down)} is unavailable")
        window: TimeWindow | None = getattr(args, "window", None)
        if window and window.end > self._as_of:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "the window ends in the future")
        if isinstance(args, m.RangeArgs):
            return self._series(args)
        if isinstance(args, m.TopDigestsArgs):
            return self._digests(args)
        if isinstance(args, m.ChangeLogArgs):
            return self._changes(args)
        wanted = args.model_dump(mode="json")
        readings = (r for r in self._readings.get(tool, []) if r.args == wanted)
        return self._answer(tool, self._latest(tool, readings, self._as_of))

    def _latest(self, tool: str, readings: Iterable[SnapshotReading], at: datetime) -> SnapshotReading:
        """The newest reading at or before ``at``. A nearer one after it is the future."""
        past = [r for r in readings if r.observed_at <= at]
        if not past:
            raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "there is no reading of this up to that time")
        latest = max(reversed(past), key=_later)  # of equal ones, the one recorded last
        if at - latest.observed_at > timedelta(seconds=TOOLS[tool].ttl_seconds):
            raise ToolFailure(ErrorCode.STALE_DATA, "the last reading of this is too old")
        if latest.error is not None:
            raise ToolFailure(latest.error, latest.message or "failed", no_data=latest.no_data)
        return latest

    def _answer(self, tool: str, reading: SnapshotReading) -> Observation:
        data = TOOLS[tool].result.model_validate(reading.data)
        return Observation(data, reading.observed_at, reading.available_at, reading.complete)

    def _digests(self, args: m.TopDigestsArgs) -> Observation:
        tool = "mysql_top_digests"
        readings = self._readings.get(tool, [])
        end = self._latest(tool, readings, args.window.end if args.window else self._as_of)
        after = m.DigestList.model_validate(end.data)
        if args.window is None:
            data = m.DigestList(digests=after.digests[: args.limit])
        else:
            start = self._latest(tool, readings, args.window.start)
            if start.observed_at == end.observed_at:
                raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "the window lies between two readings")
            rows = between(m.DigestList.model_validate(start.data), after)
            known = sorted((r for r in rows.values() if r is not None), key=lambda r: -r.total_ms)
            unknown = [digest for digest, row in rows.items() if row is None]
            data = m.DigestList(digests=known[: args.limit], unknown=unknown)
        return Observation(data, end.observed_at, end.available_at, end.complete)

    def _changes(self, args: m.ChangeLogArgs) -> Observation:
        latest = self._latest("change_log", self._readings.get("change_log", []), self._as_of)
        since = self._as_of - timedelta(minutes=args.minutes)
        recorded = m.ChangeLog.model_validate(latest.data)
        data = m.ChangeLog(changes=[c for c in recorded.changes if since <= c.at <= self._as_of])
        return Observation(data, latest.observed_at, latest.available_at, latest.complete)

    def _series(self, args: m.RangeArgs) -> Observation:
        """A recorded reading covers a stretch of the grid. Inside it, a missing sample is a gap that the
        source had; outside, nobody asked, and that is not the same."""
        asked: dict[datetime, SnapshotReading] = {}
        values: dict[datetime, float] = {}
        for reading in sorted(self._readings.get("prom_query_range", []), key=_later):
            query = m.RangeArgs.model_validate(reading.args)
            answered = reading.error is None or reading.no_data
            if (query.metric, query.target) != (args.metric, args.target) or not answered:
                continue
            instant = on_grid(query.window.start)
            while instant <= query.window.end:
                asked[instant] = reading
                values.pop(instant, None)
                instant += timedelta(seconds=SERIES_GRID)
            if reading.error is None:
                samples = m.Series.model_validate(reading.data).samples
                values |= {on_grid(sample.at): sample.value for sample in samples}

        steps = int((args.window.end - args.window.start).total_seconds() // args.step_seconds)
        wanted = [
            on_grid(args.window.start + timedelta(seconds=args.step_seconds * i)) for i in range(steps + 1)
        ]
        samples = [m.Sample(at=instant, value=values[instant]) for instant in wanted if instant in values]
        if not samples:
            if all(instant in asked for instant in wanted):
                message = "prometheus has no samples in this window"
                raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message, no_data=True)
            raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "this window was not recorded")
        data = m.Series(metric=args.metric, target=args.target, samples=samples)
        available_at = max(asked[sample.at].available_at for sample in samples)
        return Observation(data, samples[-1].at, available_at, complete=len(samples) == len(wanted))
