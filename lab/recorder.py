"""Records what the agent could have read during an experiment, through the agent's own read-only tools.

The questions and their pace are the same in every scenario, so the recording itself says nothing about the
fault. It ends at the cutoff, while the fault is still in place. The recovery and the ground truth never get
in here.
"""

import json
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

from lab.clock import now
from lab.config import STATE
from lab.probe import GROUP, LIKE_GROUP, LIKE_TOPIC, TOPIC
from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.incident import Incident, ObservationContext, Scope, Subject
from rootcause.contracts.snapshot import SamplingCost, SnapshotReading
from rootcause.resources import INVENTORY
from rootcause.tools import snapshot
from rootcause.tools.errors import ToolFailure
from rootcause.tools.models import METRIC_GRID, METRIC_TARGETS, DigestList, LogLines
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Backend

TICK = 5  # seconds
PERIODS = {"mysql_top_digests": 15, "mysql_table_indexes": 15, "change_log": 15, "mysql_explain": 30}
SETTLED = 2  # seconds after which a scrape is certainly stored: Prometheus takes milliseconds here
RATE_LOOKBACK = 30  # seconds; the first rates of a stage still cover the time before it
MAX_WATCHED = 3
WORKERS = 4  # few enough not to be a load of their own
TIMEOUT = 5.0

GROUP_TOOL = "kafka_group_describe"
FOLLOW_GROUP = "streamhub-feed-follow"
RELATION = {"viewer_id", "author_id"}
SERIES_TOOL = "prom_query_range"
LOG_TOOL = "loki_query_range"
STRETCHES = (SERIES_TOOL, LOG_TOOL)  # asked again after a failure, and checked by their answers
UNREACHABLE = (ErrorCode.SOURCE_UNAVAILABLE, ErrorCode.TIMEOUT)
FOLLOWER_PAGE = (  # of the fan-out
    "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ?"
    " AND `follower_id` > ? ORDER BY `follower_id` LIMIT ?"
)

# Raised when the recorder asks something new. 2: where the event of the complaint is, and whether the like of
# its user waits to be sent. 3: the set and the follow once more, after the queue. 5: the logs; those of 4
# lack lines without saying so (docs/execution/T1.9.md).
QUESTIONS = 5
WITH_SETS, WITH_LOGS = 3, 5
LIKE_SPAN = timedelta(seconds=10)  # what lasts longer than this is no restart
LIKE_METRICS = (("service_up", "streamhub-worker"), ("group_lag", LIKE_GROUP), ("group_members", LIKE_GROUP))

type Call = tuple[str, dict[str, Any]]


def snapshot_dir() -> Path:
    return STATE / "snapshots"


def moment(at: float) -> datetime:
    return datetime.fromtimestamp(at, UTC)


def on_grid(at: datetime) -> datetime:
    return datetime.fromtimestamp(at.timestamp() // METRIC_GRID * METRIC_GRID, UTC)


def questions(subject: Subject, path: str = "feed") -> list[Call]:
    viewer, author, video = subject.viewer_id, subject.author_id, subject.video_id
    if path == "likes":
        return [
            ("get_video_state", {"video_id": video}),
            ("get_like_consistency", {"video_id": video, "viewer_id": viewer}),
            ("get_compensation_status", {"video_id": video, "viewer_id": viewer}),
        ]
    return [
        ("get_video_state", {"video_id": video}),
        ("check_follow_relation", {"viewer_id": viewer, "author_id": author}),
        ("get_fanout_mode", {"author_id": author}),
        ("check_inbox_membership", {"viewer_id": viewer, "video_id": video}),
        ("check_outbox_membership", {"author_id": author, "video_id": video}),
        ("check_pull_follow", {"viewer_id": viewer, "author_id": author}),
    ]


def event_questions(subject: Subject, readings: Iterable[SnapshotReading]) -> list[Call]:
    """How far the worker is with the publication and with the follow. Both happened at a time that only the
    earlier answers know."""
    happened: dict[str, Any] = {}
    for r in readings:
        if r.data and r.tool == "get_video_state" and r.args["video_id"] == subject.video_id:
            happened["published"] = r.data["published_at"]
        elif r.data and r.tool == "check_follow_relation" and r.args == subject.model_dump(include=RELATION):
            happened["followed"] = r.data["since"]
    calls: list[Call] = []
    if since := happened.get("published"):
        calls.append((GROUP_TOOL, {"group": GROUP, "video_id": subject.video_id, "since": since}))
    if since := happened.get("followed"):
        about = {"viewer_id": subject.viewer_id, "author_id": subject.author_id, "since": since}
        calls.append((GROUP_TOOL, {"group": FOLLOW_GROUP} | about))
    return calls


STANDING: list[Call] = [
    *(("kafka_group_describe", {"group": group}) for group in INVENTORY.consumer_groups),
    *(("mysql_table_indexes", {"table": table}) for table in INVENTORY.tables),
    ("mysql_top_digests", {"limit": 20}),
    ("change_log", {"minutes": 120}),
]
SERVICES = sorted(INVENTORY.services)
SERIES = [(metric, target) for metric, targets in METRIC_TARGETS.items() for target in sorted(targets)]


class Recorder:
    """Runs from __enter__ until ``cut``. ``candidates`` names what a user could complain about by now, the
    latest last. A few of them are watched, so that the one in the end has a history."""

    def __init__(
        self, backend: Backend, candidates: Callable[[], Sequence[Subject]], path: str = "feed"
    ) -> None:
        self.readings: list[SnapshotReading] = []
        self.watched: list[Subject] = []
        self.broken: str | None = None
        self._backend = backend
        self._candidates = candidates
        self._path = path
        self._costs: dict[str, list[float]] = {}
        self._failed: Counter[str] = Counter()
        self._digests: list[str] = []
        self._due: dict[str, float] = {}
        self._covered = on_grid(datetime.now(UTC) - timedelta(seconds=SETTLED))  # metrics are recorded up to
        self._series_from = dict.fromkeys(SERIES, self._covered)
        self._logs_from = dict.fromkeys(SERVICES, self._covered)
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
            calls += [call for call in questions(subject, self._path) if call not in calls]
        jobs = [self._pool.submit(self._read, *call) for call in calls]
        jobs += [self._pool.submit(self._read_series, *series, metrics_until) for series in SERIES]
        jobs += [self._pool.submit(self._read_logs, service, metrics_until) for service in SERVICES]
        for job in jobs:
            job.result()
        # Where an event is can only be asked once the time of it is known, so with what was just read.
        for job in [self._pool.submit(self._read, *call) for call in self._events()]:
            job.result()
        # That a follow has left the queue only means something for a set that was read afterwards, and the
        # gap in the set only for a follow that holds after that.
        for tool in ("check_pull_follow", "check_follow_relation"):
            for job in [self._pool.submit(self._read, tool, pair) for pair in self._pairs()]:
                job.result()

    def _pairs(self) -> list[dict[str, Any]]:
        if self._path == "likes":
            return []
        pairs = {(subject.viewer_id, subject.author_id) for subject in self.watched}
        return [{"viewer_id": viewer, "author_id": author} for viewer, author in sorted(pairs)]

    def _events(self) -> list[Call]:
        if self._path == "likes":
            return []
        calls = [call for subject in self.watched for call in event_questions(subject, self.readings)]
        return [call for i, call in enumerate(calls) if call not in calls[:i]]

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
        window = {"start": min(start, until - timedelta(seconds=METRIC_GRID)), "end": until}
        args = {"metric": metric, "target": target, "window": window, "step_seconds": METRIC_GRID}
        reading = self._read("prom_query_range", args)
        if reading.error is None or reading.no_data:
            self._series_from[metric, target] = until + timedelta(seconds=METRIC_GRID)
        else:  # also the instant before: its answer may have been "nothing", which the failure took back
            self._series_from[metric, target] = window["start"]

    def _read_logs(self, service: str, until: datetime) -> None:
        """The same for the logs, as far as they have been collected. The next stretch begins there."""
        start = self._logs_from[service]
        if until <= start:
            return
        window = {"start": start, "end": until}
        reading = self._read(LOG_TOOL, {"service": service, "window": window})
        if reading.data:
            self._logs_from[service] = LogLines.model_validate(reading.data).collected_until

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
        if behind := [service for service, start in self._logs_from.items() if start < end]:
            raise RuntimeError(f"the logs were not recorded to the end: {behind[0]}")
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
            symptom="like_gap" if self._path == "likes" else "feed_missing",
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
        ids = complaint.model_dump()
        kept = [r for r in self.readings if all(r.args.get(name) in (None, own) for name, own in ids.items())]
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


# ---- is the recording of any use? ----


def arrived(recorded: snapshot.Snapshot) -> bool:
    """Whether the recording itself ends with the video in the inbox, or the like in MySQL. The load generator
    looks a little later than the recorder, so it may still call something missing that has just arrived."""
    asked = recorded.incident.subject
    ends = {"check_inbox_membership": "present", "get_like_consistency": "viewer_stored"}
    last = {
        r.tool: r.data[ends[r.tool]]
        for r in sorted(recorded.readings, key=lambda r: r.observed_at)
        if r.tool in ends and r.data and r.args["video_id"] == asked.video_id
    }
    return any(last.values())


def series_calls(window: TimeWindow, series: Sequence[tuple[str, str]] = SERIES) -> list[Call]:
    span = window.model_dump(mode="json")
    return [
        (
            "prom_query_range",
            {"metric": metric, "target": target, "window": span, "step_seconds": METRIC_GRID},
        )
        for metric, target in series
    ]


def log_calls(window: TimeWindow) -> list[Call]:
    span = window.model_dump(mode="json")
    return [(LOG_TOOL, {"service": service, "window": span}) for service in SERVICES]


def gaps(
    recorded: snapshot.Snapshot, fan_out: bool = True, path: str = "feed", likes_too: bool = False
) -> list[str]:
    """What the diagnosis of any of the scenarios needs and this recording cannot answer.

    Without this, a recording of a dead data source would pass, since every question was asked. ``fan_out``:
    the load makes the worker page through followers, so MySQL has to know the statement and its plan."""
    group, topic = (LIKE_GROUP, LIKE_TOPIC) if path == "likes" else (GROUP, TOPIC)
    needed = [
        ("produce_rate", topic),
        ("consume_rate", group),
        ("group_lag", group),
        ("group_members", group),
    ]
    if likes_too:
        needed += [(metric, LIKE_GROUP) for metric in ("consume_rate", "group_lag", "group_members")]
    needed += [("service_up", service) for service in sorted(INVENTORY.services)]
    calls = [
        *questions(recorded.incident.subject, path),
        ("kafka_group_describe", {"group": group}),
        ("mysql_table_indexes", {"table": "interaction_like_record" if path == "likes" else "user_follow"}),
        ("change_log", {}),
    ]
    if likes_too:
        calls.append(("kafka_group_describe", {"group": LIKE_GROUP}))
    undated: list[str] = []
    if path != "likes":
        events = event_questions(recorded.incident.subject, recorded.readings)
        if len(events) < 2:
            undated = ["events: nobody knows when the video was published or the author followed"]
        calls += events
    for window in (recorded.incident.baseline, recorded.incident.window):
        calls.append(("mysql_top_digests", {"limit": 20, "window": window.model_dump(mode="json")}))
        calls += series_calls(window, needed)
        calls += log_calls(window)
    replay = ReplayBackend(recorded)
    failed = [(call, answer) for call in calls if "error" in (answer := _answer(replay, call))]
    missing = undated + [
        f"{tool} {args.get('metric', '')}: {answer['error']}" for (tool, args), answer in failed
    ]
    # A source that could not be reached at the cutoff was the lab's own trouble, not part of the incident.
    # Left in, it would tell the scenarios apart. Sources are only hidden on purpose, by the replay.
    last = {(r.tool, json.dumps(r.args, sort_keys=True)): r for r in recorded.readings}
    lost = {
        r.tool
        for r in last.values()
        if r.error in UNREACHABLE
        and not r.no_data
        and r.tool not in STRETCHES
        and recorded.manifest.as_of - r.observed_at <= timedelta(seconds=TOOLS[r.tool].ttl_seconds)
    }
    missing += [f"{tool}: the source was unreachable at the cutoff" for tool in sorted(lost)]
    if fan_out:
        spans = [w.model_dump(mode="json") for w in (recorded.incident.baseline, recorded.incident.window)]
        before, during = (_answer(replay, ("mysql_top_digests", {"limit": 20, "window": w})) for w in spans)
        rows = before.get("digests", [])
        page = [r["digest_id"] for r in rows if r["statement"] == FOLLOWER_PAGE and r["executions"]]
        if not page:
            return [*missing, "mysql_top_digests: no follower query in the baseline"]
        if page[0] not in {r["digest_id"] for r in during.get("digests", [])}:  # zero executions are fine
            missing.append("mysql_top_digests: the follower query is unknown in the window")
        plan = _answer(replay, ("mysql_explain", {"digest_id": page[0]}))
        if "error" in plan or plan["observed_at"] < recorded.incident.window.start:
            missing.append("mysql_explain: no plan of the follower query from the window")
    return missing


# ---- live against replay ----


def _answer(backend: Backend, call: Call) -> dict[str, Any]:
    tool, args = call
    try:
        seen = backend.run(tool, TOOLS[tool].args.model_validate(args), TIMEOUT)
        return {
            "complete": seen.complete,
            "observed_at": seen.observed_at,
            **seen.data.model_dump(mode="json"),
        }
    except ToolFailure as failure:
        return {"error": failure.code.value, "no_data": failure.no_data}


def metrics_end(recorded: snapshot.Snapshot, as_of: datetime) -> datetime | None:
    """The end of the latest ten seconds for which a replay at this moment has all metrics about likes. The
    recorder asks for them every few seconds only, so the last ones are not in yet."""
    replay = ReplayBackend(recorded, as_of=as_of)
    end = on_grid(as_of)
    while end - LIKE_SPAN >= recorded.incident.window.start and as_of - end < LIKE_SPAN:
        calls = series_calls(TimeWindow(start=end - LIKE_SPAN, end=end), LIKE_METRICS)
        if all(_answer(replay, call).get("complete") for call in calls):
            return end
        end -= timedelta(seconds=METRIC_GRID)
    return None


def answers_all(recorded: snapshot.Snapshot, calls: Sequence[Call], as_of: datetime) -> bool:
    replay = ReplayBackend(recorded, as_of=as_of)
    return all("error" not in _answer(replay, call) for call in calls)


def compare(recorded: snapshot.Snapshot, live: Backend) -> list[dict[str, Any]]:
    """Asks both the same, right after the cutoff. The system moves on, so counters may differ by now;
    what a diagnosis rests on must not."""
    replay = ReplayBackend(recorded)
    calls = [
        (r.tool, r.args)
        for r in {(r.tool, str(r.args)): r for r in recorded.readings}.values()
        if r.tool not in STRETCHES
    ]
    for window in (recorded.incident.window, recorded.incident.baseline):
        calls += series_calls(window) + log_calls(window)
    with ThreadPoolExecutor(WORKERS) as pool:
        answers = list(pool.map(lambda call: _answer(live, call), calls))
    result = []
    for (tool, args), now_live in zip(calls, answers, strict=True):
        then = _answer(replay, (tool, args))
        sides = {"live": now_live, "replay": then}
        about = {
            name: {side: str(a[name]) if name in a else None for side, a in sides.items()}
            for name in ("error", "no_data", "observed_at", "complete")
        }
        # The times differ by design. That a side is incomplete is a difference like any other.
        fields = sorted(k for k in then.keys() & now_live.keys() - {"observed_at"} if then[k] != now_live[k])
        result.append({"tool": tool, "args": args, **about, "differs_in": fields})
    return result
