"""Records what the agent could have read during an experiment, through the agent's own read-only tools.

The questions and their pace are the same in every scenario, so the recording itself says nothing about the
fault. It ends at the cutoff, while the fault is still in place. The recovery and the ground truth never get
in here.
"""

import threading
import time
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

from lab.clock import now
from lab.config import STATE
from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import Incident, ObservationContext, Scope, Subject
from rootcause.contracts.snapshot import SamplingCost, SnapshotReading
from rootcause.resources import INVENTORY
from rootcause.tools import snapshot
from rootcause.tools.errors import ToolFailure
from rootcause.tools.models import METRIC_TARGETS, DigestList
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import SERIES_GRID, ReplayBackend, on_grid
from rootcause.tools.toolbox import Backend

TICK = 5  # seconds
PERIODS = {"mysql_top_digests": 15, "mysql_table_indexes": 15, "change_log": 15, "mysql_explain": 30}
SETTLED = 2  # seconds after which a scrape is certainly stored: Prometheus takes milliseconds here
RATE_LOOKBACK = 30  # seconds; the first rates of a stage still cover the time before it
MAX_WATCHED = 3
WORKERS = 4  # few enough not to be a load of their own
TIMEOUT = 5.0

type Call = tuple[str, dict[str, Any]]


def snapshot_dir() -> Path:
    return STATE / "snapshots"


def moment(at: float) -> datetime:
    return datetime.fromtimestamp(at, UTC)


def questions(subject: Subject) -> list[Call]:
    viewer, author, video = subject.viewer_id, subject.author_id, subject.video_id
    return [
        ("get_video_state", {"video_id": video}),
        ("check_follow_relation", {"viewer_id": viewer, "author_id": author}),
        ("get_fanout_mode", {"author_id": author}),
        ("check_inbox_membership", {"viewer_id": viewer, "video_id": video}),
        ("check_outbox_membership", {"author_id": author, "video_id": video}),
        ("check_pull_follow", {"viewer_id": viewer, "author_id": author}),
    ]


STANDING: list[Call] = [
    *(("kafka_group_describe", {"group": group}) for group in INVENTORY.consumer_groups),
    *(("mysql_table_indexes", {"table": table}) for table in INVENTORY.tables),
    ("mysql_top_digests", {"limit": 20}),
    ("change_log", {"minutes": 120}),
]
SERIES = [(metric, target) for metric, targets in METRIC_TARGETS.items() for target in sorted(targets)]


class Recorder:
    """Runs from __enter__ until ``cut``. ``candidates`` names what a user could complain about by now, the
    latest last. A few of them are watched, so that the one in the end has a history."""

    def __init__(self, backend: Backend, candidates: Callable[[], Sequence[Subject]]) -> None:
        self.readings: list[SnapshotReading] = []
        self.watched: list[Subject] = []
        self.broken: str | None = None
        self._backend = backend
        self._candidates = candidates
        self._costs: dict[str, list[float]] = {}
        self._failed: Counter[str] = Counter()
        self._digests: list[str] = []
        self._due: dict[str, float] = {}
        self._covered = on_grid(datetime.now(UTC) - timedelta(seconds=SETTLED))  # metrics are recorded up to
        self._series_from = dict.fromkeys(SERIES, self._covered)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> Self:
        self._pool = ThreadPoolExecutor(WORKERS)
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._halt()
        self._pool.shutdown(cancel_futures=True)

    def _halt(self) -> None:
        self._stop.set()
        self._thread.join()

    def _run(self) -> None:
        try:
            due = now()
            while not self._stop.is_set():
                self._choose()
                self._tick(on_grid(datetime.now(UTC) - timedelta(seconds=SETTLED)))
                due = max(due + TICK, now())
                self._stop.wait(due - now())
        except Exception as error:
            self.broken = f"{type(error).__name__}: {error}"

    def _choose(self) -> None:
        candidates = self._candidates()
        self.watched = [subject for subject in self.watched if subject in candidates]
        for subject in reversed(candidates):
            if len(self.watched) < MAX_WATCHED and subject not in self.watched:
                self.watched.append(subject)

    def _tick(self, metrics_until: datetime, everything: bool = False) -> None:
        started = now()
        calls = [*STANDING, *(("mysql_explain", {"digest_id": digest}) for digest in self._digests)]
        for tool in {tool for tool, _ in calls}:
            if everything or started >= self._due.get(tool, 0):
                self._due[tool] = started + PERIODS.get(tool, TICK) - 0.5  # half a second of jitter
            else:
                calls = [call for call in calls if call[0] != tool]
        for subject in self.watched:
            calls += [call for call in questions(subject) if call not in calls]
        jobs = [self._pool.submit(self._read, *call) for call in calls]
        jobs += [self._pool.submit(self._read_series, *series, metrics_until) for series in SERIES]
        for job in jobs:
            job.result()

    def _read(self, tool: str, args: dict[str, Any]) -> SnapshotReading:
        parsed = TOOLS[tool].args.model_validate(args)
        asked_at, started = datetime.now(UTC), time.monotonic()
        try:
            seen = self._backend.run(tool, parsed, TIMEOUT)
        except ToolFailure as failure:
            self._failed[tool] += not failure.no_data
            answer = {"error": failure.code, "message": failure.message, "no_data": failure.no_data}
            times = {"observed_at": asked_at, "available_at": max(asked_at, datetime.now(UTC))}
        else:
            answer = {"data": seen.data.model_dump(mode="json"), "complete": seen.complete}
            times = {"observed_at": seen.observed_at, "available_at": seen.available_at}
            if isinstance(seen.data, DigestList):
                self._digests = [row.digest_id for row in seen.data.digests]
        self._costs.setdefault(tool, []).append((time.monotonic() - started) * 1000)
        reading = SnapshotReading(tool=tool, args=parsed.model_dump(mode="json"), **times, **answer)
        self.readings.append(reading)
        return reading

    def _read_series(self, metric: str, target: str, until: datetime) -> None:
        """The stretch since the last answer. After a failure the next call asks for the same again."""
        start = self._series_from[metric, target]
        if until < start:
            return
        # A window has two ends, so a single new instant is asked for together with the one before it.
        window = {"start": min(start, until - timedelta(seconds=SERIES_GRID)), "end": until}
        args = {"metric": metric, "target": target, "window": window, "step_seconds": SERIES_GRID}
        reading = self._read("prom_query_range", args)
        if reading.error is None or reading.no_data:
            self._series_from[metric, target] = until + timedelta(seconds=SERIES_GRID)

    def cut(self, complaint: Subject | None = None) -> tuple[Subject, datetime, datetime]:
        """Reads everything once more and ends the recording. Returns the object of the complaint, the end of
        the incident window and the cutoff."""
        self._halt()
        if self.broken:
            raise RuntimeError(self.broken)
        if complaint is None:
            self._choose()
            if not self.watched:
                raise RuntimeError("there is nothing to complain about")
            complaint = self.watched[0]  # the one that was watched longest
        self.watched = [complaint]
        end = on_grid(datetime.now(UTC))
        time.sleep(max(0.0, end.timestamp() + SETTLED - time.time()))
        self._tick(end, everything=True)
        if behind := [name for name, start in self._series_from.items() if start <= end]:
            raise RuntimeError(f"metrics were not recorded to the end: {behind[0]}")
        return complaint, end, max(datetime.now(UTC), *(r.available_at for r in self.readings))

    def save(
        self,
        incident_id: str,
        *,
        complaint: Subject,
        context: ObservationContext,
        baseline: TimeWindow,
        window: TimeWindow,
        as_of: datetime,
    ) -> snapshot.Snapshot:
        incident = Incident(
            incident_id=incident_id,
            entry="complaint",
            symptom="feed_missing",
            observed_at=window.end,
            subject=complaint,
            context=context,
            window=window,
            baseline=baseline,
            services=sorted(INVENTORY.services),
            scope_ref=f"incident:{incident_id}",
        )
        scope = Scope(
            scope_ref=incident.scope_ref,
            environment="lab",
            viewer_ids={complaint.viewer_id},
            author_ids={complaint.author_id},
            video_ids={complaint.video_id},
        )
        # Whatever else was watched is nobody's business, and out of scope anyway.
        own = questions(complaint)
        personal = {tool for tool, _ in own}
        kept = [r for r in self.readings if r.tool not in personal or (r.tool, r.args) in own]
        sampling = {
            tool: SamplingCost(
                period_seconds=PERIODS.get(tool, TICK),
                readings=len(costs),
                failed=self._failed[tool],
                total_ms=round(sum(costs)),
                max_ms=round(max(costs)),
            )
            for tool, costs in sorted(self._costs.items())
        }
        return snapshot.save(
            snapshot_dir() / incident_id,
            incident=incident,
            scope=scope,
            readings=sorted(kept, key=lambda r: (r.available_at, r.observed_at)),
            as_of=as_of,
            streamhub_commit=INVENTORY.commit,
            sampling=sampling,
        )


# ---- live against replay ----


def _answer(backend: Backend, call: Call) -> dict[str, Any]:
    tool, args = call
    try:
        return backend.run(tool, TOOLS[tool].args.model_validate(args), TIMEOUT).data.model_dump(mode="json")
    except ToolFailure as failure:
        return {"error": failure.code.value}


def compare(recorded: snapshot.Snapshot, live: Backend) -> list[dict[str, Any]]:
    """Asks both the same, right after the cutoff. The system moves on, so counters may differ by now;
    what a diagnosis rests on must not."""
    replay = ReplayBackend(recorded)
    calls = [
        (r.tool, r.args)
        for r in {(r.tool, str(r.args)): r for r in recorded.readings}.values()
        if r.tool != "prom_query_range"
    ]
    for window in (recorded.incident.window, recorded.incident.baseline):
        start = on_grid(window.start) + timedelta(seconds=SERIES_GRID)
        for metric, target in SERIES:
            span = {"start": start, "end": on_grid(window.end)}
            args = {"metric": metric, "target": target, "window": span, "step_seconds": SERIES_GRID}
            calls.append(("prom_query_range", args))
    with ThreadPoolExecutor(WORKERS) as pool:
        answers = list(pool.map(lambda call: _answer(live, call), calls))
    result = []
    for (tool, args), now_live in zip(calls, answers, strict=True):
        then = _answer(replay, (tool, args))
        shown = {k: str(v) for k, v in args.items() if k != "window"}
        errors = {"live": now_live.get("error"), "replay": then.get("error")}
        fields = sorted(k for k in then.keys() & now_live.keys() if then[k] != now_live[k])
        result.append({"tool": tool, "args": shown, "errors": errors, "differs_in": fields})
    return result
