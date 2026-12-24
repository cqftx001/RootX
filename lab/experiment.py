"""One experiment: baseline, injection, symptom, recovery under the same load, and an honest verdict.

Everything written here is ground truth. It stays in .lab/truth, away from what an agent may read; the
agent's side of an incident is only the change log and the running system.
"""

import contextlib
import json
import os
import random
import signal
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, fields, replace
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path
from typing import Any, get_type_hints

from lab import normal, probe, seed, services
from lab.clock import now
from lab.config import AGENT_ENV, STATE
from lab.faults import (
    Fault,
    IndexThenWorker,
    LikeDispatchPending,
    MissingIndex,
    NotConfirmed,
    PublishSurge,
    PullRelationGap,
    WorkerDown,
    wait_for_members,
)
from lab.probe import GROUP, LIKE_GROUP, Probe
from lab.recorder import (
    MAX_WATCHED,
    QUESTIONS,
    RATE_LOOKBACK,
    Recorder,
    answers_all,
    arrived,
    compare,
    gaps,
    metrics_end,
    moment,
    questions,
    snapshot_dir,
)
from lab.stages import HEALTHY_SECONDS, LATE_SECONDS, Stage, judge, summarize, undecided
from lab.traffic import LikeTraffic, Publication, Read, Traffic
from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import ObservationContext, Subject
from rootcause.resources import INVENTORY
from rootcause.tools import snapshot
from rootcause.tools.live import LiveBackend
from rootcause.tools.snapshot import SnapshotError


@dataclass(frozen=True)
class Params:
    mode: str = "PUSH"  # of the authors who publish; PULL is the control that has no fan-out
    publish_rate: float = 5  # per second, all authors together
    read_rate: float = 10  # each of the ten readers refreshes once a second
    baseline: float = 60  # seconds; also the start offset of the fault
    hold: float = 60
    settle: float = 30  # healthy seconds required after the recovery
    surge_rate: float = 50  # publish_surge only
    peak_rate: float = 0  # an ordinary peak during the symptom stage, next to any fault
    restart_worker: bool = False  # a real, harmless restart, two minutes before the fault
    log_change: bool = False  # whether an operator logged the change behind missing_index
    unrelated_changes: int = 1  # 0..3 entries in the change log that explain nothing
    seed: int = 0  # picks those entries
    second_at: float = 25  # index_then_worker only: seconds into the symptom stage
    record: bool = False  # keep what the agent could read, for replay
    path: str = "feed"  # what the users do and complain about; "likes" goes with mode=PULL
    like_rate: float = 2  # path=likes only, instead of publish_rate
    likes_too: float = 0  # likes per second next to the publications of path=feed

    def __post_init__(self) -> None:
        if self.mode not in ("PUSH", "PULL") or not 0 <= self.unrelated_changes <= len(UNRELATED):
            raise ValueError("mode is PUSH or PULL, unrelated_changes is 0..3")
        if self.path not in ("feed", "likes") or (self.path == "likes" and self.mode != "PULL"):
            raise ValueError("path is feed or likes, and likes are given to the videos of mode=PULL")
        if min(self.publish_rate, self.read_rate, self.like_rate, self.baseline, self.hold, self.settle) <= 0:
            raise ValueError("rates and durations are positive")
        if self.likes_too < 0 or (self.likes_too and (self.path, self.mode) != ("feed", "PUSH")):
            raise ValueError("likes_too goes with path=feed and mode=PUSH")
        if self.record and self.baseline < 2 * RATE_LOOKBACK:
            raise ValueError(f"a recording needs a baseline of at least {2 * RATE_LOOKBACK} seconds")

    @property
    def group(self) -> str:
        """The consumer the path depends on."""
        return LIKE_GROUP if self.path == "likes" else GROUP

    @property
    def rate(self) -> float:
        return self.like_rate if self.path == "likes" else self.publish_rate

    @classmethod
    def parse(cls, arguments: list[str]) -> "Params":
        kinds = get_type_hints(cls)
        values: dict[str, Any] = {}
        for argument in arguments:
            name, _, text = argument.partition("=")
            if name not in kinds:
                raise ValueError(f"unknown parameter {name!r}, use {', '.join(f.name for f in fields(cls))}")
            if kinds[name] is bool and text not in ("true", "false"):
                raise ValueError(f"{name} is true or false")
            values[name] = text == "true" if kinds[name] is bool else kinds[name](text)
        if values.get("path") == "likes":
            values.setdefault("mode", "PULL")
        return cls(**values)


UNRELATED = (
    ("streamhub-worker", "config", "日志级别 INFO 调整为 DEBUG"),
    ("streamhub-web", "deploy", "前端静态资源发布"),
    ("streamhub-api", "config", "Swagger 页面访问白名单更新"),
)

FAULTS: dict[str, Callable[[Params], Fault]] = {
    "missing_index": lambda params: MissingIndex(),
    "worker_down": lambda params: WorkerDown(params.group),
    "publish_surge": lambda params: PublishSurge(params.surge_rate),
    "index_then_worker": lambda params: IndexThenWorker(),
    "pull_relation_gap": lambda params: PullRelationGap(),
    "like_dispatch_pending": lambda params: LikeDispatchPending(),
}
ON_LIKES = ("worker_down", "like_dispatch_pending", "no_fault", "like_window")  # with path=likes
SCENARIOS = (*FAULTS, "no_fault", "pull_author", "like_window")
WITH_LIKES = ("worker_down", "no_fault")  # with likes_too: one cause and two symptoms, or none

# Which observations suffice, and which exclude the look-alikes (plan 11.4). Any one of the sets is enough.
# All of them have to come from the symptom window; "before" is the baseline window.
EVIDENCE: dict[str, dict[str, list[dict[str, str]]]] = {
    "missing_index": {
        "accepted": [
            {
                "mysql_table_indexes": "user_follow lacks idx_followers",
                "mysql_explain": "the follower page does not use idx_followers",
                "kafka_group_describe": "the video, published and sent, waits in the queue",
            },
            {
                "mysql_table_indexes": "user_follow lacks idx_followers",
                "mysql_top_digests": "the follower page examines at least ten times the rows of before",
                "kafka_group_describe": "the video, published and sent, waits in the queue",
            },
        ],
        "refutes_alternatives": [
            {"kafka_group_describe": "the fan-out group has a member"},
            {"prom_query_range:consume_rate": "above zero, and below the rate of before"},
        ],
    },
    "worker_down": {
        "accepted": [
            {
                "kafka_group_describe": "the fan-out group has no members, and the video waits in the queue",
                "prom_query_range:service_up": "0 for streamhub-worker",
            },
        ],
        "refutes_alternatives": [{"prom_query_range:produce_rate": "as before"}],
    },
    "publish_surge": {
        "accepted": [
            {
                "prom_query_range:produce_rate": "at least twice the rate of before",
                "prom_query_range:consume_rate": "not below the rate of before",
                "prom_query_range:group_lag": "grows",
                "kafka_group_describe": "the video, published and sent, waits in the queue",
            }
        ],
        "refutes_alternatives": [
            {"mysql_table_indexes": "no index is missing"},
            {"mysql_top_digests": "the follower page examines less than twice the rows of before"},
            {"kafka_group_describe": "the fan-out group has a member"},
        ],
    },
    "pull_relation_gap": {
        "accepted": [
            {
                "get_fanout_mode": "PULL",
                "check_follow_relation": "following, and no event about it is unsent",
                "check_pull_follow": "absent, also after the look at the queue",
                "check_inbox_membership": "absent",
                "get_video_state": "published",
                "check_outbox_membership": "present",
                "kafka_group_describe": "the follow does not wait in the queue",
            }
        ],
        "refutes_alternatives": [],
    },
    "pull_author": {
        "accepted": [
            {
                "get_fanout_mode": "PULL",
                "check_follow_relation": "following",
                "check_pull_follow": "present",
                "check_outbox_membership": "present",
            }
        ],
        "refutes_alternatives": [],
    },
}


LIKE_EVIDENCE: dict[str, dict[str, list[dict[str, str]]]] = {
    "worker_down": {
        "accepted": [
            {
                "get_like_consistency": "the user's like is in Redis and not in MySQL",
                "kafka_group_describe": "the write-behind group has no members, and likes pile up",
                "prom_query_range:service_up": "0 for streamhub-worker, for ten seconds at least",
            },
            {
                "get_like_consistency": "the user's like is in Redis and not in MySQL",
                "prom_query_range:group_members": "0 for the write-behind group at the end",
                "prom_query_range:service_up": "0 for streamhub-worker, for ten seconds at least",
                "prom_query_range:group_lag": "above 0 for the write-behind group at the end",
            },
        ],
        "refutes_alternatives": [
            {"get_compensation_status": "the user's like is not waiting to be sent again"}
        ],
    },
    "like_dispatch_pending": {
        "accepted": [
            {
                "get_like_consistency": "the user's like is in Redis and not in MySQL",
                "get_compensation_status": "the user's like waits to be sent again for ten seconds",
            }
        ],
        "refutes_alternatives": [{"kafka_group_describe": "the write-behind group has a member and no lag"}],
    },
}
# With likes_too: what shows that the likes suffer from the same stopped worker.
LIKES_SUFFER = {
    "prom_query_range:group_members": "the write-behind group has members until the worker stops, then none",
    "prom_query_range:group_lag": "grows for the write-behind group from then on",
}
FIRST_ALERT = {"feed": "following_feed_delivery_delay", "likes": "like_persistence_delay"}


STORED_MARGIN = 0.5  # seconds; the load generator looks five times a second


class EnvironmentFailure(Exception):
    """The lab was not fit for a measurement. Says nothing about the fault."""


# ---- files ----


def truth_dir() -> Path:
    return STATE / "truth"


def active_file() -> Path:
    return STATE / "active.json"


def quarantine_file() -> Path:
    return STATE / "quarantine.json"


def write_json(path: Path, value: object) -> None:
    """Whole or not at all: a half-written journal could not be recovered from."""
    path.parent.mkdir(parents=True, exist_ok=True)
    draft = path.with_suffix(".tmp")
    draft.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    draft.replace(path)


def iso(at: float) -> str:
    return datetime.fromtimestamp(at, UTC).isoformat(timespec="milliseconds")


# ---- recovery that survives the process ----


@contextlib.contextmanager
def stoppable() -> Iterator[None]:
    """SIGTERM and a closed terminal unwind like Ctrl-C does, so that the recovery runs.

    A signal that is ignored on purpose, as under nohup, stays ignored.
    """

    def stop(number: int, _: object) -> None:
        raise KeyboardInterrupt(signal.Signals(number).name)

    numbers = [n for n in (signal.SIGTERM, signal.SIGHUP) if signal.getsignal(n) is not signal.SIG_IGN]
    previous = {number: signal.signal(number, stop) for number in numbers}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


@contextlib.contextmanager
def uninterrupted() -> Iterator[None]:
    """A handler that does nothing, not SIG_IGN: a service started in here would inherit that, and could
    never be stopped again."""
    numbers = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    previous = {number: signal.signal(number, lambda *_: None) for number in numbers}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


def read_journal() -> dict[str, Any]:
    return json.loads(active_file().read_text(encoding="utf-8"))


def observable() -> bool:
    """Whether the fault in the journal belongs to an experiment that is running right now."""
    record = read_journal()
    process = services.process_identity(record["pid"])
    return bool(process) and process == record["process"] and record["phase"] == "injected"


def undo(fault: Fault, guard: Callable[[], None]) -> dict[str, Any]:
    """Recovers and confirms it. If that fails, no further experiment may use this lab.

    The journal stays: the caller removes it once the business is back to normal as well.
    """
    # From here on, this is no longer the fault an agent should look at. The recovery matters more than that.
    with contextlib.suppress(OSError):
        write_json(active_file(), read_journal() | {"phase": "recovering"})
    try:
        guard()
        fault.recover()
        confirmed = fault.verify_recovered()
    except (Exception, SystemExit) as error:
        quarantine(f"{fault.type} was not recovered: {error}")
        raise EnvironmentFailure(f"recovery failed, the lab is quarantined: {error}") from error
    return confirmed


def quarantine(reason: str) -> None:
    write_json(quarantine_file(), {"at": iso(now()), "reason": reason})


def recover_leftover(guard: Callable[[], None]) -> None:
    """After a crash or SIGKILL the fault is still in place. The next command that needs the lab undoes it."""
    if not active_file().exists():
        return
    record = read_journal()
    print(f"undoing {record['scenario']} of the interrupted run {record['incident_id']}")
    params = Params(**record["params"])
    undo(FAULTS[record["scenario"]](params), guard)
    wait_for_backlog(params.group)
    if params.likes_too:
        wait_for_backlog(LIKE_GROUP)
    # Whether the business is well is checked next, by the delivery in seed or by the baseline of a run.
    active_file().unlink()


def wait_for_backlog(group: str = GROUP, limit: float = 0, timeout: float = 180) -> list[probe.Reading]:
    """Until the consumer has caught up. If it does not, the lab is of no use any more."""
    source, deadline = Probe(group), time.monotonic() + timeout
    readings = [source.reading()]
    while readings[-1].lag > limit:
        if time.monotonic() > deadline:
            quarantine("the backlog did not drain")
            raise EnvironmentFailure("the backlog did not drain, the lab is quarantined")
        time.sleep(1)
        readings.append(source.reading())
    return readings


# ---- the run ----


class Run:
    def __init__(self, scenario: str, params: Params, guard: Callable[[], None]) -> None:
        if scenario == "publish_surge" and params.peak_rate:
            raise ValueError("publish_surge sets the rate itself, peak_rate would replace it")
        if scenario == "pull_relation_gap" and params.mode != "PULL":
            raise ValueError("pull_relation_gap is about authors in mode=PULL")
        if scenario == "index_then_worker" and not 10 <= params.second_at <= params.hold - 20:
            raise ValueError("both parts of the fault need time to show")
        if params.path == "likes" and scenario not in ON_LIKES:
            raise ValueError(f"with path=likes choose one of {', '.join(ON_LIKES)}")
        if scenario in ("like_dispatch_pending", "like_window") and params.path != "likes":
            raise ValueError(f"{scenario} is about path=likes")
        if params.likes_too and scenario not in WITH_LIKES:
            raise ValueError(f"with likes_too choose one of {', '.join(WITH_LIKES)}")
        self.scenario = scenario
        self.params = params
        self.guard = guard  # proves that this is the isolated lab; called before every change
        self.incident_id = str(uuid.uuid4())
        self.stages: list[Stage] = []
        self.beside: tuple[Probe, Traffic] | None = None  # the likes of likes_too
        self.like_stages: dict[str, Stage] = {}
        self.plans: dict[str, dict[str, object]] = {}
        self.late: list[dict[str, str]] = []
        self.injected: dict[str, Any] | None = None
        self.added: dict[str, Any] | None = None  # the second part of the fault
        self._fault: Fault | None = None
        self.recovered: dict[str, Any] | None = None
        self.observed: dict[str, Any] = {}
        self.changes: list[dict[str, str]] = []
        self.recording: dict[str, Any] | None = None
        self.recording_failure: str | None = None
        self.symptom_from = 0.0  # a complaint is about something published from here on
        self.restarted = False
        self.started_at: str | None = None
        self.stopped_at: str | None = None

    def execute(self) -> dict[str, Any]:
        self._write("environment_failure", "interrupted")  # replaced below; every attempt is counted
        try:
            with stoppable():
                validity, reason = self._measure()
        except (EnvironmentFailure, NotConfirmed, probe.Unreadable) as failure:
            validity, reason = "environment_failure", str(failure)
        except BaseException as error:
            self._write("environment_failure", f"interrupted: {type(error).__name__} {error}")
            raise
        return self._write(validity, reason)

    def _measure(self) -> tuple[str, str]:
        params = self.params
        baseline_seconds = params.baseline
        self.guard()
        check_ready(params.mode, params.group)
        probe_source = Probe(params.group)
        clear_change_log()
        if params.restart_worker:
            self._restart_worker()
            self._log_change(now(), "streamhub-worker", "restart", "worker 例行重启")
            baseline_seconds = max(baseline_seconds, 120)
        chosen = random.Random(params.seed)
        for change in chosen.sample(UNRELATED, params.unrelated_changes):
            self._log_change(now() - chosen.uniform(60, 1500), *change)

        load = (
            LikeTraffic(params.like_rate, params.read_rate)
            if params.path == "likes"
            else Traffic(params.mode, params.publish_rate, params.read_rate)
        )
        askable = candidates_for_likes if params.path == "likes" else candidates
        likes = None
        if params.likes_too:
            check_ready("PULL", LIKE_GROUP)
            likes = LikeTraffic(params.likes_too, params.read_rate)
        with likes or contextlib.nullcontext(), load as traffic:
            self.beside = (Probe(LIKE_GROUP), likes) if likes else None
            live = LiveBackend(agent_settings())
            recorder = None
            if params.record:
                recorder = Recorder(
                    live, lambda: [subject(p) for p in askable(traffic, self.symptom_from)], params.path
                )
            with recorder or contextlib.nullcontext():
                return self._staged(traffic, probe_source, baseline_seconds, recorder)

    def _staged(
        self, traffic: Traffic, probe_source: Probe, baseline_seconds: float, recorder: Recorder | None
    ) -> tuple[str, str]:
        params = self.params
        time.sleep(5)  # the first requests open connections and fill caches
        baseline = self._stage("baseline", baseline_seconds, probe_source, traffic)
        if not baseline.healthy:
            raise EnvironmentFailure(f"unhealthy before any fault: p95 delay {baseline.delay_p95}")
        if self.beside and not self.like_stages["baseline"].healthy:
            raise EnvironmentFailure("the likes were unhealthy before any fault")
        if self.scenario == "pull_author":
            if recorder:  # as long a window as in the other scenarios
                self._hold(probe_source, traffic)
            self.observed = normal.pull_author()
            check_generator(traffic)
            if recorder:
                names = Subject.model_fields.keys() & self.observed.keys()
                asked = Subject(**{name: self.observed[name] for name in names})
                context = ObservationContext(refresh=False, cursor=self.observed["old_cursor"])
                self._cut(recorder, asked, context)
            return normal.judge(self.observed)
        if self.scenario == "no_fault":
            symptom = self._hold(probe_source, traffic, recorder)
            self._check_recording()
            if self.beside and not self.like_stages["symptom"].healthy:
                raise EnvironmentFailure("the likes were late without a fault")
            return judge(symptom, None)
        if self.scenario == "like_window":
            symptom = self._hold(probe_source, traffic, recorder)
            self._check_recording()
            return normal.judge_window(symptom)
        fault = self._fault = FAULTS[self.scenario](params)
        self.guard()
        self._open_journal(self.scenario)
        try:
            self.started_at = iso(now())
            fault.inject(traffic)
            if self.scenario in ("missing_index", "index_then_worker") and params.log_change:
                self._log_change(now(), "mysql", "schema", "user_follow 表结构变更")
            self.injected = fault.verify_injected()
            symptom = self._hold(probe_source, traffic, recorder)
        finally:
            with uninterrupted():
                self.recovered = undo(fault, self.guard)
                self.stopped_at = iso(now())
        signature = fault.signature(baseline, symptom)
        self.observed = {"signature": signature}
        drained = wait_for_backlog(params.group, 2 * params.rate)
        write_json(self.folder / "draining.json", [probe.as_record(reading) for reading in drained])
        if self.beside:
            wait_for_backlog(LIKE_GROUP, 2 * params.likes_too)
        # The same load has to be served as well as before, not merely the cause be gone.
        after = self._stage("recovered", params.settle, probe_source, traffic)
        if not after.healthy or (self.beside and not self.like_stages["recovered"].healthy):
            quarantine(f"p95 delay {after.delay_p95} after the recovery")
            raise EnvironmentFailure("not healthy after the recovery, the lab is quarantined")
        active_file().unlink()
        self._check_recording()  # only now: the lab had to be put in order first
        if self.beside:
            before, during = self.like_stages["baseline"], self.like_stages["symptom"]
            shown = WorkerDown(LIKE_GROUP).signature(before, during)
            self.observed["likes"] = {"signature": shown}
            suffered, why = judge(during, shown)
            if suffered != "effective":
                raise EnvironmentFailure(f"the likes were not affected as planned: {why}")
        return judge(symptom, signature)

    def _cut_traffic(self, recorder: Recorder, traffic: Traffic) -> None:
        """The complaint is about a publication that is late by now, if there is one."""
        as_of = self._cut(recorder, None, ObservationContext(refresh=True))
        asked = Subject(**self.recording["complaint"])  # a video has many likes, so the user matters, too
        publication = next(p for p in list(traffic.publications) if subject(p) == asked)
        recorded = snapshot.load(snapshot_dir() / self.incident_id)
        unseen = publication.seen_at is None or publication.seen_at > as_of
        self.recording["unseen_at_cutoff"] = unseen and not arrived(recorded)
        if self.scenario == "like_window":
            stored = publication.delivered_at
            first = first_look(recorded, stored) if stored else None
            if stored is None or first is None:
                self.recording = None
                raise EnvironmentFailure("no complete reading fell between the like and its storage")
            self.recording["first_look"] = {
                "as_of": first.isoformat(),
                "expected_verdict": "observing",
                "stored_by": iso(stored),
            }

    def _cut(self, recorder: Recorder, complaint: Subject | None, context: ObservationContext) -> float:
        """Ends the recording while the fault is still there, and compares it with the running system."""
        baseline, symptom = self.stages[0], self.stages[1]
        try:
            complaint, end, as_of = recorder.cut(complaint)
            recorded = recorder.save(
                self.incident_id,
                complaint=complaint,
                context=context,
                baseline=TimeWindow(start=moment(baseline.start + RATE_LOOKBACK), end=moment(baseline.end)),
                window=TimeWindow(start=moment(symptom.start), end=end),
                as_of=as_of,
            )
            missing = gaps(
                recorded, self.params.mode == "PUSH", self.params.path, bool(self.params.likes_too)
            )
            compared = compare(recorded, LiveBackend(agent_settings()))
            write_json(self.folder / "live_check.json", compared)
        except (RuntimeError, SnapshotError, OSError, ValueError) as error:
            raise EnvironmentFailure(f"the recording failed: {error}") from error
        if missing:
            raise EnvironmentFailure(f"the recording lacks {'; '.join(missing)}")
        self.recording = {
            "questions": QUESTIONS,
            "snapshot_id": recorded.manifest.snapshot_id,
            "as_of": iso(as_of.timestamp()),
            "complaint": complaint.model_dump(exclude_none=True),
            "live_check": {
                "asked": len(compared),
                "different_values": sum(bool(c["differs_in"]) for c in compared),
                "only_live": sum(bool(c["error"]["replay"]) > bool(c["error"]["live"]) for c in compared),
                "only_replay": sum(bool(c["error"]["live"]) > bool(c["error"]["replay"]) for c in compared),
            },
        }
        return as_of.timestamp()

    def _restart_worker(self) -> None:
        """Between stop and start this is the same state as worker_down, so it is undone the same way."""
        self._open_journal("worker_down")
        try:
            services.stop("worker")
        finally:
            with uninterrupted():
                undo(WorkerDown(self.params.group), self.guard)
        wait_for_backlog(self.params.group)
        active_file().unlink()

    def _open_journal(self, scenario: str) -> None:
        """Before the change, so that there is no moment in which a crash leaves an unknown fault."""
        owner = {"pid": os.getpid(), "process": services.process_identity(os.getpid())}
        write_json(active_file(), {**self._record(), "scenario": scenario, "phase": "injected", **owner})

    def _hold(self, source: Probe, traffic: Traffic, recorder: Recorder | None = None) -> Stage:
        normal_rate = traffic.publish_rate
        if self.params.peak_rate:
            traffic.publish_rate = self.params.peak_rate
        try:
            symptom = self._stage("symptom", self.params.hold, source, traffic)
            if recorder:  # still under the same load
                try:
                    self._cut_traffic(recorder, traffic)
                except EnvironmentFailure as failure:
                    self.recording, self.recording_failure = None, str(failure)
            return symptom
        finally:
            traffic.publish_rate = normal_rate

    def _check_recording(self) -> None:
        if self.recording_failure:
            raise EnvironmentFailure(self.recording_failure)

    def _stage(self, name: str, seconds: float, source: Probe, traffic: Traffic) -> Stage:
        costs = [probe.follower_page()]
        readings = [source.reading()]
        likes = [self.beside[0].reading()] if self.beside else []
        loads = [traffic, *([self.beside[1]] if self.beside else [])]
        if name == "symptom":
            self.symptom_from = readings[0].at
        try:
            if traffic.mode == "PUSH":
                self.plans[name] = probe.follower_plan(seed.PUSH_AUTHORS[0])
            while readings[-1].at - readings[0].at < seconds:
                self._wait(traffic)
                if name == "symptom":
                    self._add_second(source, readings[-1].at - readings[0].at)
                readings.append(source.reading())
                if self.beside:
                    likes.append(self.beside[0].reading())
            costs.append(probe.follower_page())
            start, end = readings[0].at, readings[-1].at
            # The load and the fault go on until each publication was seen or is certainly late.
            while (
                any(undecided(load.publications, load.reads, start, end) for load in loads)
                and now() < end + LATE_SECONDS
            ):
                self._wait(traffic)
        finally:  # an interrupted stage keeps what it has
            # The load goes on, so the record, the summary and the affected list share one copy.
            decided = now()
            publications = [replace(p) for p in list(traffic.publications)]
            reads = [replace(r) for r in list(traffic.reads)]
            self._save_raw(name, readings, costs, publications, reads, decided)
            if self.beside:
                liked = [replace(p) for p in list(self.beside[1].publications)]
                listed = [replace(r) for r in list(self.beside[1].reads)]
                self._save_raw(f"{name}_likes", likes, [], liked, listed, decided)
        check_generator(traffic)
        stage = summarize(name, readings, publications, reads, (costs[0], costs[1]), decided)
        if name == "symptom":
            self.late = [
                {"video_id": p.video, "author_id": str(p.author), "viewer_id": str(p.fan)}
                for p in publications
                if p.tracked and p.accepted_at and p.accepted_at <= decided and start <= p.at < end
                if (min(p.seen_at, decided) if p.seen_at else decided) - p.at >= LATE_SECONDS
            ]
        self.stages.append(stage)
        if self.beside:
            self.like_stages[name] = summarize(name, likes, liked, listed, (None, None), decided)
        return stage

    def _add_second(self, source: Probe, elapsed: float) -> None:
        if self.scenario == "like_window" and not self.restarted and elapsed >= self.params.hold / 3:
            self.restarted = True
            self.guard()
            self._log_change(now(), "streamhub-worker", "restart", "worker 例行重启")
            self._restart_worker()
        if self.scenario == "index_then_worker" and not self.added and elapsed >= self.params.second_at:
            self.guard()

            def begins() -> None:
                self.added = {"at": iso(now())}  # known even if what follows is interrupted

            seen = self._fault.add(source, begins)
            if not self.added:
                raise NotConfirmed("the worker was gone before it was to be stopped")
            self.added |= seen | {"confirmed_at": iso(now())}

    def _wait(self, traffic: Traffic) -> None:
        time.sleep(1)
        check_generator(traffic)
        if self.beside:
            check_generator(self.beside[1])

    def _save_raw(
        self,
        name: str,
        readings: list[probe.Reading],
        costs: list[probe.QueryCost | None],
        publications: list[Publication],
        reads: list[Read],
        decided: float,
    ) -> None:
        start = readings[0].at
        write_json(
            self.folder / f"{name}.json",
            {
                "decided": decided,  # what happened later was not known to the summary
                "readings": [probe.as_record(reading) for reading in readings],
                "follower_query_totals": [cost and asdict(cost) for cost in costs],
                "publications": [asdict(p) for p in publications if p.at >= start],
                "reads": [asdict(r) for r in reads if r.at >= start],
            },
        )

    def _log_change(self, at: float, service: str, kind: str, summary: str) -> None:
        moment = datetime.fromtimestamp(at, UTC)
        with probe.root_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO rootcause.change_log (changed_at, service, kind, summary)"
                " VALUES (%s, %s, %s, %s)",
                (moment.replace(tzinfo=None), service, kind, summary),
            )
        self.changes.append({"at": iso(at), "service": service, "kind": kind, "summary": summary})

    @property
    def folder(self) -> Path:
        return truth_dir() / self.incident_id

    def _record(self) -> dict[str, Any]:
        return {"incident_id": self.incident_id, "scenario": self.scenario, "params": asdict(self.params)}

    def _write(self, validity: str, reason: str) -> dict[str, Any]:
        fault = FAULTS[self.scenario](self.params) if self.scenario in FAULTS else None
        causes = fault.causes if fault else []
        started = [self.started_at, self.added and self.added["at"]]  # of each cause
        effective = validity == "effective"
        verdict = {"effective": "fault", "control": "normal", "indistinguishable": "unknown"}.get(validity)
        if self.scenario == "publish_surge" and validity == "no_impact":
            verdict = "observing"
        # The complaint has to fit the label: late if there is an impact, delivered if there is none.
        unseen = (self.recording or {}).get("unseen_at_cutoff")
        fits = unseen is None or unseen == (validity in ("effective", "indistinguishable"))
        usable = bool(self.recording) and verdict is not None and fits
        window = next((stage for stage in self.stages if stage.name == "symptom"), None)
        truth = self._record() | {
            "streamhub_commit": INVENTORY.commit,
            "validity": validity,
            "reason": reason,
            "injected_factors": [
                cause | {"started_at": at, "stopped_at": self.stopped_at}
                for cause, at in zip(causes, started, strict=False)
                if at
            ],
            "effective_causes": causes if effective else [],
            "expected_verdict_at_cutoff": verdict,  # null: not usable as a sample
            "expected_first_alert": FIRST_ALERT[self.params.path] if effective else None,
            "affected": self.late,  # the tracked ones; others were late, too
            "evidence": evidence_of(self.scenario, self.params.path),
            # The same cause on the other path, and what shows it there.
            "also_affected": {"likes": LIKES_SUFFER} if effective and self.params.likes_too else {},
            "recording": self.recording and self.recording | {"usable": usable},  # null: nothing recorded
            "symptom_window": [iso(window.start), iso(window.end)] if window else None,
            "change_log": self.changes,
            "injection_confirmed": self.injected,
            "second_injection": self.added,
            "recovery_method": fault.recovery if fault else None,
            "recovery_confirmed": self.recovered,
            "follower_plans": self.plans,
            "observed": self.observed,
            "thresholds": {"late_seconds": LATE_SECONDS, "healthy_seconds": HEALTHY_SECONDS},
            "stages": [_dated(stage) for stage in self.stages],
            "like_stages": [_dated(stage) for stage in self.like_stages.values()],
        }
        write_json(self.folder / "truth.json", truth)
        return truth


def _dated(stage: Stage) -> dict[str, Any]:
    return asdict(stage) | {"start": iso(stage.start), "end": iso(stage.end)}


def evidence_of(scenario: str, path: str = "feed") -> dict[str, Any] | None:
    if path == "likes":
        return LIKE_EVIDENCE.get(scenario)
    if scenario == "index_then_worker":  # each cause needs its own; they are not each other's look-alikes
        parts = {"mysql.missing_index": "missing_index", "kafka.consumer_down": "worker_down"}
        return {kind: {"accepted": EVIDENCE[part]["accepted"]} for kind, part in parts.items()}
    return EVIDENCE.get(scenario)


def agent_settings() -> ReadOnlySettings:
    return ReadOnlySettings(**{k.removeprefix("ROOTCAUSE_").lower(): v for k, v in AGENT_ENV.items()})


def subject(publication: Publication) -> Subject:
    author, viewer = str(publication.author), str(publication.fan)
    return Subject(author_id=author, viewer_id=viewer, video_id=publication.video)


def candidates(traffic: Traffic, since: float) -> list[Publication]:
    """What a fan could ask about, latest last: publications that are overdue, or without any, recent ones."""
    due = now() - LATE_SECONDS
    old = [p for p in list(traffic.publications) if p.tracked and p.accepted_at and since <= p.at <= due]
    return [p for p in old if p.seen_at is None] or old[-3:]


def candidates_for_likes(traffic: Traffic, since: float) -> list[Publication]:
    """Likes are also watched while they are fresh, whatever was injected: the harmless wait is over within
    seconds. Last comes the oldest that was not seen yet, before it those that took longest."""
    likes = [p for p in list(traffic.publications) if p.tracked and p.accepted_at and p.at >= since]
    seen = sorted((p for p in likes if p.seen_at), key=lambda p: p.seen_at - p.at)
    unseen = sorted((p for p in likes if not p.seen_at), key=lambda p: p.at)[:1]
    return [*seen, *unseen][-MAX_WATCHED:]


def first_look(recorded: snapshot.Snapshot, stored_by: float) -> datetime | None:
    """The first moment at which the recording knows the like from Redis only and has everything else that a
    diagnosis needs. ``stored_by``: when the load generator found it in MySQL. The moment has to lie before
    that, or the wait would be over in truth. At the cutoff, the recording must know the like as stored."""
    limit = moment(stored_by - STORED_MARGIN)
    asked = recorded.incident.subject
    [like] = [call for call in questions(asked, "likes") if call[0] == "get_like_consistency"]
    tries = sorted((r for r in recorded.readings if (r.tool, r.args) == like), key=lambda r: r.observed_at)
    if not tries or not tries[-1].data or not tries[-1].data["viewer_stored"]:
        return None
    for before, after in pairwise(tries):
        if before.data and before.data["viewer_cached"] and not before.data["viewer_stored"]:
            calls = [*questions(asked, "likes"), ("kafka_group_describe", {"group": LIKE_GROUP})]
            for at in sorted({r.available_at for r in recorded.readings}):
                if not before.available_at <= at < min(after.observed_at, limit):
                    continue
                if answers_all(recorded, [*calls, ("change_log", {})], at) and metrics_end(recorded, at):
                    return at
    return None


def check_generator(traffic: Traffic) -> None:
    if traffic.broken:
        raise EnvironmentFailure(f"the load generator failed: {traffic.broken[0]}")


def clear_change_log() -> None:
    with probe.root_connection() as connection, connection.cursor() as cursor:
        cursor.execute("DELETE FROM rootcause.change_log")


def wrong_authors(mode: str) -> list[int]:
    """Authors of the load whose fans or fan-out mode differ from what the experiment assumes."""
    authors = seed.PUSH_AUTHORS if mode == "PUSH" else seed.PULL_AUTHORS
    with probe.root_connection() as connection, connection.cursor() as cursor:
        # The fans of an author are all ids of the range with one remainder, so counting those is exact.
        cursor.execute(
            "SELECT followee_id, fanout_mode, upgrade_requested, COUNT(*),"
            " SUM(follower_id BETWEEN %s AND %s AND MOD(follower_id - %s - 7 * followee_id, 10) = 0)"
            " FROM streamhub.user_follow JOIN streamhub.user_stat ON user_id = followee_id"
            " WHERE followee_id BETWEEN %s AND %s GROUP BY followee_id, fanout_mode, upgrade_requested",
            (seed.LOAD_FANS[0], seed.LOAD_FANS[-1], seed.LOAD_FANS[0], authors[0], authors[-1]),
        )
        stored = {author: tuple(rest) for author, *rest in cursor.fetchall()}
    pipeline = seed.app_redis().pipeline()
    checked = []
    for author in authors:
        fans = seed.fans_of(author)
        pipeline.get(f"fanout_mode:{author}")
        checked.append((author, (None, mode)))
        for fan in fans if mode == "PULL" else [max(fans)]:
            pipeline.sismember(f"pull_follow:{fan}", author)
            checked.append((author, (int(mode == "PULL"),)))
    seeded = (mode, 0, seed.LOAD_FANS_PER_AUTHOR, seed.LOAD_FANS_PER_AUTHOR)
    wrong = {author for author in authors if stored.get(author) != seeded}
    for (author, allowed), value in zip(checked, pipeline.execute(), strict=True):
        if value not in allowed:
            wrong.add(author)
    return sorted(wrong)


def check_ready(mode: str, group: str = GROUP) -> None:
    """The baseline conditions that need no traffic."""
    if quarantine_file().exists():
        reason = json.loads(quarantine_file().read_text(encoding="utf-8"))["reason"]
        raise EnvironmentFailure(f"quarantined ({reason}); run destroy and up")
    if down := [name for name, healthy in probe.service_state().items() if not healthy]:
        raise EnvironmentFailure(f"not healthy: {', '.join(down)}")
    if missing := probe.missing_indexes():
        raise EnvironmentFailure(f"missing indexes: {missing}")
    if wrong := wrong_authors(mode):
        raise EnvironmentFailure(f"the load data of {len(wrong)} {mode} authors is not as seeded, run seed")
    if waiting := probe.waiting_likes():
        raise EnvironmentFailure(f"{waiting} likes of an earlier run still wait to be sent again")
    wait_for_members(1, group)
    wait_for_backlog(group)


# ---- reports ----


def show(truth: dict[str, Any]) -> None:
    print(f"{truth['incident_id']}  {truth['scenario']}  {truth['validity']}: {truth['reason']}")
    header = ("stage", "in/s", "out/s", "members", "lag", "delay p50/p95/max", "rows/query", "read p95")
    print("  " + " | ".join(header))
    likes = [stage | {"name": f"{stage['name']} (likes)"} for stage in truth["like_stages"]]
    for stage in (*truth["stages"], *likes):
        delays = "/".join(_number(stage[f"delay_{name}"]) for name in ("p50", "p95", "max"))
        if stage["unseen"]:
            delays = f"{delays} (>=, {stage['unseen']} unseen)"
        cells = (
            stage["name"],
            _number(stage["produce_rate"]),
            _number(stage["consume_rate"]),
            f"{stage['min_members']}..{stage['max_members']}",
            str(stage["lag_at_end"]),
            f"{delays} s",
            _number(stage["rows_per_query"]),
            f"{_number(stage['read_p95_ms'])} ms",
        )
        print("  " + " | ".join(cells))


def _number(value: float | None) -> str:
    return "-" if value is None else f"{value:.1f}"


def report() -> None:
    """All attempts, so that runs that did not work are not forgotten."""
    counts: dict[str, Counter[str]] = {}
    for file in sorted(truth_dir().glob("*/truth.json")):
        truth = json.loads(file.read_text(encoding="utf-8"))
        likes = truth["params"].get("path") == "likes"  # older runs do not have the parameter
        name = truth["scenario"] + (
            " (likes)" if likes else "" if truth["params"]["mode"] == "PUSH" else " (PULL)"
        )
        name += " (and likes)" if truth["params"].get("likes_too") else ""
        counts.setdefault(name, Counter())[truth["validity"]] += 1
    for name, found in sorted(counts.items()):
        parts = ", ".join(f"{validity} {number}" for validity, number in sorted(found.items()))
        line = f"{name}: {sum(found.values())} runs, {parts}"
        if injected := sum(found[v] for v in ("effective", "no_impact", "indistinguishable")):
            line += f"; no impact in {found['no_impact']} of {injected} completed injections"
        print(line)
