"""Answers tool calls from a recording, as they would have been answered at the cutoff.

There is no way from here to a live source: a question the recording cannot answer fails.
"""

from collections.abc import Collection
from datetime import datetime, timedelta
from typing import Any, Literal

from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import models as m
from rootcause.tools.errors import ToolFailure
from rootcause.tools.readings import later, latest, statements
from rootcause.tools.registry import TOOLS
from rootcause.tools.snapshot import Snapshot
from rootcause.tools.toolbox import Observation


def _given(args: dict[str, Any]) -> dict[str, Any]:
    """A recording may be older than an optional argument."""
    return {name: value for name, value in args.items() if value is not None}


def overlap(one: TimeWindow, other: TimeWindow) -> bool:
    return one.start < other.end and other.start < one.end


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
        if isinstance(args, m.LogArgs):
            return self._logs(args)
        if isinstance(args, m.TopDigestsArgs):
            return self._digests(args)
        if isinstance(args, m.ChangeLogArgs):
            return self._changes(args)
        wanted = args.model_dump(mode="json", exclude_none=True)
        readings = (r for r in self._readings.get(tool, []) if _given(r.args) == wanted)
        return self._answer(tool, latest(tool, readings, self._as_of))

    def _answer(self, tool: str, reading: SnapshotReading) -> Observation:
        data = TOOLS[tool].result.model_validate(reading.data)
        return Observation(data, reading.observed_at, reading.available_at, reading.complete)

    def _digests(self, args: m.TopDigestsArgs) -> Observation:
        tool = "mysql_top_digests"
        readings = self._readings.get(tool, [])
        if args.window:
            return statements(readings, args.window, args.limit)
        end = latest(tool, readings, self._as_of)
        data = m.DigestList(digests=m.DigestList.model_validate(end.data).digests[: args.limit])
        return Observation(data, end.observed_at, end.available_at, end.complete)

    def _changes(self, args: m.ChangeLogArgs) -> Observation:
        last = latest("change_log", self._readings.get("change_log", []), self._as_of)
        # Counted from the reading, not from the cutoff: what was logged in between is not known.
        since = last.observed_at - timedelta(minutes=args.minutes)
        recorded = m.ChangeLog.model_validate(last.data)
        data = m.ChangeLog(changes=[c for c in recorded.changes if since <= c.at <= last.observed_at])
        return Observation(data, last.observed_at, last.available_at, last.complete)

    def _logs(self, args: m.LogArgs) -> Observation:
        """The recorded stretches side by side. Where one is missing, nobody knows what was logged."""
        asked, wanted = args.window, []
        for reading in self._readings.get("loki_query_range", []):
            query = m.LogArgs.model_validate(reading.args)
            if query.service == args.service and overlap(query.window, asked):
                wanted.append((query.window, reading))
        good = [r for _, r in sorted(wanted, key=lambda pair: pair[0].start) if r.error is None]
        if not good:
            if failed := [r for _, r in wanted]:
                last = max(failed, key=later)
                raise ToolFailure(last.error, last.message, no_data=last.no_data)
            raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "the logs of this window were not recorded")
        lines: list[m.LogLine] = []
        reached, whole = asked.start, True
        for reading in good:
            query, recorded = m.LogArgs.model_validate(reading.args), m.LogLines.model_validate(reading.data)
            if recorded.collected_until <= reached:
                continue
            # One that was only collected in part goes on in the next stretch.
            holes = not reading.complete and recorded.collected_until >= query.window.end
            whole &= query.window.start <= reached and len(recorded.lines) < query.limit and not holes
            until = min(recorded.collected_until, asked.end)
            lines += [line for line in recorded.lines if reached <= line.at < until]
            reached = until
        if reached == asked.start:
            raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "the logs of this window were not recorded")
        complete = whole and reached == asked.end and len(lines) < args.limit
        lines.sort(key=lambda line: line.at, reverse=True)
        data = m.LogLines(service=args.service, lines=lines[: args.limit], collected_until=reached)
        return Observation(data, reached, max(r.available_at for r in good), complete=complete)

    def _series(self, args: m.RangeArgs) -> Observation:
        """Three kinds of missing: the source had no sample, the source did not answer, nobody asked."""
        answered: dict[datetime, SnapshotReading] = {}
        failed: dict[datetime, SnapshotReading] = {}
        values: dict[datetime, float] = {}
        for reading in sorted(self._readings.get("prom_query_range", []), key=later):
            query = m.RangeArgs.model_validate(reading.args)
            if (query.metric, query.target) != (args.metric, args.target):
                continue
            if reading.error is not None and not reading.no_data:
                for instant in query.instants:
                    failed[instant] = reading
                    if instant not in values:  # an older "nothing there" no longer stands
                        answered.pop(instant, None)
                continue
            for instant in query.instants:
                answered[instant] = reading
                failed.pop(instant, None)
                values.pop(instant, None)
            if reading.error is None:
                values |= {s.at: s.value for s in m.Series.model_validate(reading.data).samples}

        wanted = args.instants
        samples = [m.Sample(at=instant, value=values[instant]) for instant in wanted if instant in values]
        if not samples:
            unanswered = [instant for instant in wanted if instant not in answered]
            if not unanswered:
                message = "prometheus has no samples in this window"
                raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message, no_data=True)
            if error := next((failed[i] for i in unanswered if i in failed), None):
                raise ToolFailure(error.error, error.message)
            raise ToolFailure(ErrorCode.NOT_IN_SNAPSHOT, "this window was not recorded")
        data = m.Series(metric=args.metric, target=args.target, samples=samples)
        available_at = max(answered[sample.at].available_at for sample in samples)
        return Observation(data, samples[-1].at, available_at, complete=len(samples) == len(wanted))
