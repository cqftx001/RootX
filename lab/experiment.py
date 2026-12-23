"""One experiment: baseline, injection, symptom, recovery under the same load, and an honest verdict.

Everything written here is ground truth. It stays in .lab/truth, away from what an agent may read; the
agent's side of an incident is only the change log and the running system.
"""

import contextlib
import json
import random
import signal
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_type_hints

from lab import normal, probe, seed, services
from lab.clock import now
from lab.config import STATE
from lab.faults import Fault, MissingIndex, NotConfirmed, PublishSurge, WorkerDown, wait_for_members
from lab.probe import Probe
from lab.stages import HEALTHY_SECONDS, LATE_SECONDS, Stage, judge, open_publications, summarize
from lab.traffic import Traffic
from rootcause.resources import INVENTORY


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

    def __post_init__(self) -> None:
        if self.mode not in ("PUSH", "PULL") or not 0 <= self.unrelated_changes <= len(UNRELATED):
            raise ValueError("mode is PUSH or PULL, unrelated_changes is 0..3")
        if min(self.publish_rate, self.read_rate, self.baseline, self.hold, self.settle) <= 0:
            raise ValueError("rates and durations are positive")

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
        return cls(**values)


UNRELATED = (
    ("streamhub-worker", "config", "日志级别 INFO 调整为 DEBUG"),
    ("streamhub-web", "deploy", "前端静态资源发布"),
    ("streamhub-api", "config", "Swagger 页面访问白名单更新"),
)

FAULTS: dict[str, Callable[[Params], Fault]] = {
    "missing_index": lambda params: MissingIndex(),
    "worker_down": lambda params: WorkerDown(),
    "publish_surge": lambda params: PublishSurge(params.surge_rate),
}
SCENARIOS = (*FAULTS, "no_fault", "pull_author")

# Which observations suffice, and which exclude the look-alikes (plan 11.4). Any one of the sets is enough.
# All of them have to come from the symptom window; "before" is the baseline window.
EVIDENCE: dict[str, dict[str, list[dict[str, str]]]] = {
    "missing_index": {
        "accepted": [
            {
                "mysql_table_indexes": "user_follow lacks idx_followers",
                "mysql_explain": "the follower page does not use idx_followers",
            },
            {
                "mysql_table_indexes": "user_follow lacks idx_followers",
                "mysql_top_digests": "the follower page examines at least ten times the rows of before",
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
                "kafka_group_describe": "the fan-out group has no members",
                "prom_query_range:service_up": "0 for streamhub-worker",
            },
            {
                "prom_query_range:group_members": "0 for the fan-out group",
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
            }
        ],
        "refutes_alternatives": [
            {"mysql_table_indexes": "no index is missing"},
            {"mysql_top_digests": "the follower page examines as many rows as before"},
            {"kafka_group_describe": "the fan-out group has a member"},
        ],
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
    numbers = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    previous = {number: signal.signal(number, signal.SIG_IGN) for number in numbers}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


def undo(fault: Fault, guard: Callable[[], None]) -> dict[str, Any]:
    """Recovers and confirms it. If that fails, no further experiment may use this lab.

    The journal stays: the caller removes it once the business is back to normal as well.
    """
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
    record = json.loads(active_file().read_text(encoding="utf-8"))
    print(f"undoing {record['scenario']} of the interrupted run {record['incident_id']}")
    with uninterrupted():
        undo(FAULTS[record["scenario"]](Params(**record["params"])), guard)
        # The next experiment starts with a baseline under load and injects nothing unless that is healthy.
        active_file().unlink()


# ---- the run ----


class Run:
    def __init__(self, scenario: str, params: Params, guard: Callable[[], None]) -> None:
        if scenario == "publish_surge" and params.peak_rate:
            raise ValueError("publish_surge sets the rate itself, peak_rate would replace it")
        self.scenario = scenario
        self.params = params
        self.guard = guard  # proves that this is the isolated lab; called before every change
        self.incident_id = str(uuid.uuid4())
        self.stages: list[Stage] = []
        self.plans: dict[str, dict[str, object]] = {}
        self.late: list[dict[str, str]] = []
        self.injected: dict[str, Any] | None = None
        self.recovered: dict[str, Any] | None = None
        self.observed: dict[str, Any] = {}
        self.changes: list[dict[str, str]] = []
        self.started_at: str | None = None
        self.stopped_at: str | None = None

    def execute(self) -> dict[str, Any]:
        self._write("environment_failure", "interrupted")  # replaced below; every attempt is counted
        try:
            with stoppable():
                validity, reason = self._measure()
        except (EnvironmentFailure, NotConfirmed) as failure:
            validity, reason = "environment_failure", str(failure)
        except BaseException as error:
            self._write("environment_failure", f"interrupted: {type(error).__name__} {error}")
            raise
        return self._write(validity, reason)

    def _measure(self) -> tuple[str, str]:
        params = self.params
        baseline_seconds = params.baseline
        self.guard()
        check_ready(params.mode)
        probe_source = Probe()
        clear_change_log()
        if params.restart_worker:
            self._restart_worker()
            self._log_change(now(), "streamhub-worker", "restart", "worker 例行重启")
            baseline_seconds = max(baseline_seconds, 120)
        chosen = random.Random(params.seed)
        for change in chosen.sample(UNRELATED, params.unrelated_changes):
            self._log_change(now() - chosen.uniform(60, 1500), *change)

        with Traffic(params.mode, params.publish_rate, params.read_rate) as traffic:
            time.sleep(5)  # the first requests open connections and fill caches
            baseline = self._stage("baseline", baseline_seconds, probe_source, traffic)
            if not baseline.healthy:
                raise EnvironmentFailure(f"unhealthy before any fault: p95 delay {baseline.delay_p95}")
            if self.scenario == "pull_author":
                self.observed = normal.pull_author()
                return normal.judge(self.observed)
            if self.scenario == "no_fault":
                symptom = self._hold(probe_source, traffic)
                return judge(symptom, None)
            fault = FAULTS[self.scenario](params)
            self.guard()
            self._open_journal(self.scenario)
            try:
                self.started_at = iso(now())
                fault.inject(traffic)
                if self.scenario == "missing_index" and params.log_change:
                    self._log_change(now(), "mysql", "schema", "user_follow 表结构变更")
                self.injected = fault.verify_injected()
                symptom = self._hold(probe_source, traffic)
            finally:
                with uninterrupted():
                    self.recovered = undo(fault, self.guard)
                    self.stopped_at = iso(now())
            signature = fault.signature(baseline, symptom)
            self.observed = {"signature": signature}
            self._drain(probe_source)
            # The same load has to be served as well as before, not merely the cause be gone.
            after = self._stage("recovered", params.settle, probe_source, traffic)
            if not after.healthy:
                quarantine(f"p95 delay {after.delay_p95} after the recovery")
                raise EnvironmentFailure("not healthy after the recovery, the lab is quarantined")
            active_file().unlink()
            return judge(symptom, signature)

    def _restart_worker(self) -> None:
        """Between stop and start this is the same state as worker_down, so it is undone the same way."""
        self._open_journal("worker_down")
        try:
            services.stop("worker")
        finally:
            with uninterrupted():
                undo(WorkerDown(), self.guard)
        active_file().unlink()

    def _open_journal(self, scenario: str) -> None:
        """Before the change, so that there is no moment in which a crash leaves an unknown fault."""
        write_json(active_file(), self._record() | {"scenario": scenario})

    def _hold(self, source: Probe, traffic: Traffic) -> Stage:
        normal_rate = traffic.publish_rate
        if self.params.peak_rate:
            traffic.publish_rate = self.params.peak_rate
        try:
            return self._stage("symptom", self.params.hold, source, traffic)
        finally:
            traffic.publish_rate = normal_rate

    def _stage(self, name: str, seconds: float, source: Probe, traffic: Traffic) -> Stage:
        costs = [probe.follower_page()]
        readings = [source.reading()]
        try:
            if traffic.mode == "PUSH":
                self.plans[name] = probe.follower_plan(seed.PUSH_AUTHORS[0])
            while readings[-1].at - readings[0].at < seconds:
                self._wait(traffic)
                readings.append(source.reading())
            costs.append(probe.follower_page())
            start, end = readings[0].at, readings[-1].at
            # The load and the fault go on until each publication was seen or is certainly late.
            while open_publications(traffic.publications, start, end) and now() < end + LATE_SECONDS:
                self._wait(traffic)
        finally:  # an interrupted stage keeps what it has
            self._save_raw(name, readings, costs, traffic)
        stage = summarize(
            name,
            readings,
            list(traffic.publications),
            list(traffic.reads),
            (costs[0], costs[1]),
            decided=now(),
        )
        if name == "symptom":
            self.late = [
                {"video_id": p.video, "author_id": str(p.author), "viewer_id": str(p.fan)}
                for p in traffic.publications
                if p.tracked
                and p.video
                and start <= p.at < end
                and (p.seen_at or stage.decided) - p.at >= LATE_SECONDS
            ]
        self.stages.append(stage)
        return stage

    def _wait(self, traffic: Traffic) -> None:
        time.sleep(1)
        if traffic.broken:
            raise EnvironmentFailure(f"the load generator failed: {traffic.broken[0]}")

    def _save_raw(
        self, name: str, readings: list[probe.Reading], costs: list[probe.QueryCost | None], traffic: Traffic
    ) -> None:
        start = readings[0].at
        write_json(
            self.folder / f"{name}.json",
            {
                "readings": [probe.as_record(reading) for reading in readings],
                "follower_query_totals": [cost and asdict(cost) for cost in costs],
                "publications": [asdict(p) for p in list(traffic.publications) if p.at >= start],
                "reads": [asdict(r) for r in list(traffic.reads) if r.at >= start],
            },
        )

    def _drain(self, source: Probe, timeout: float = 180) -> None:
        deadline = time.monotonic() + timeout
        drained = [source.reading()]
        while drained[-1].lag > 2 * self.params.publish_rate:
            if time.monotonic() > deadline:
                quarantine("the backlog did not drain")
                raise EnvironmentFailure("the backlog did not drain, the lab is quarantined")
            time.sleep(1)
            drained.append(source.reading())
        write_json(self.folder / "draining.json", [probe.as_record(reading) for reading in drained])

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
        cause = {"type": fault.type, "target": fault.target} if fault else None
        effective = validity == "effective"
        verdict = {"effective": "fault", "control": "normal", "indistinguishable": "unknown"}.get(validity)
        if self.scenario == "publish_surge" and validity == "no_impact":
            verdict = "observing"
        window = next((stage for stage in self.stages if stage.name == "symptom"), None)
        truth = self._record() | {
            "streamhub_commit": INVENTORY.commit,
            "validity": validity,
            "reason": reason,
            "injected_factors": [cause | {"started_at": self.started_at, "stopped_at": self.stopped_at}]
            if cause and self.started_at
            else [],
            "effective_causes": [cause] if cause and effective else [],
            "expected_verdict_at_cutoff": verdict,  # null: not usable as a sample
            "expected_first_alert": "following_feed_delivery_delay" if effective else None,
            "affected": self.late if effective else [],  # the tracked ones; others were late, too
            "evidence": EVIDENCE.get(self.scenario),
            "symptom_window": [iso(window.start), iso(window.end)] if window else None,
            "change_log": self.changes,
            "injection_confirmed": self.injected,
            "recovery_method": fault.recovery if fault else None,
            "recovery_confirmed": self.recovered,
            "follower_plans": self.plans,
            "observed": self.observed,
            "thresholds": {"late_seconds": LATE_SECONDS, "healthy_seconds": HEALTHY_SECONDS},
            "stages": [
                asdict(stage) | {"start": iso(stage.start), "end": iso(stage.end)} for stage in self.stages
            ],
        }
        write_json(self.folder / "truth.json", truth)
        return truth


def clear_change_log() -> None:
    with probe.root_connection() as connection, connection.cursor() as cursor:
        cursor.execute("DELETE FROM rootcause.change_log")


def wrong_authors(mode: str) -> list[int]:
    """Authors of the load whose fans or fan-out mode differ from what the experiment assumes."""
    authors = seed.PUSH_AUTHORS if mode == "PUSH" else seed.PULL_AUTHORS
    with probe.root_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT user_id, fanout_mode, upgrade_requested,"
            " (SELECT COUNT(*) FROM user_follow WHERE followee_id = user_id) FROM user_stat"
            " WHERE user_id BETWEEN %s AND %s",
            (authors[0], authors[-1]),
        )
        stored = {user: tuple(rest) for user, *rest in cursor.fetchall()}
    redis = seed.app_redis()
    wrong = []
    for author in authors:
        as_seeded = stored.get(author) == (mode, 0, seed.LOAD_FANS_PER_AUTHOR)
        cached = redis.get(f"fanout_mode:{author}")
        pulled = redis.sismember(f"pull_follow:{max(seed.fans_of(author))}", author)
        if not as_seeded or cached not in (None, mode) or bool(pulled) != (mode == "PULL"):
            wrong.append(author)
    return wrong


def check_ready(mode: str, timeout: float = 120) -> None:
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
    wait_for_members(1)
    source, deadline = Probe(), time.monotonic() + timeout
    while lag := source.reading().lag:
        if time.monotonic() > deadline:
            raise EnvironmentFailure(f"{lag} events are still waiting")
        time.sleep(1)


# ---- reports ----


def show(truth: dict[str, Any]) -> None:
    print(f"{truth['incident_id']}  {truth['scenario']}  {truth['validity']}: {truth['reason']}")
    header = ("stage", "in/s", "out/s", "members", "lag", "delay p50/p95/max", "rows/query", "read p95")
    print("  " + " | ".join(header))
    for stage in truth["stages"]:
        delays = "/".join(_number(stage[f"delay_{name}"]) for name in ("p50", "p95", "max"))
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
        name = truth["scenario"] + ("" if truth["params"]["mode"] == "PUSH" else " (PULL)")
        counts.setdefault(name, Counter())[truth["validity"]] += 1
    for name, found in sorted(counts.items()):
        parts = ", ".join(f"{validity} {number}" for validity, number in sorted(found.items()))
        line = f"{name}: {sum(found.values())} runs, {parts}"
        if injected := sum(found[v] for v in ("effective", "no_impact", "indistinguishable")):
            line += f"; no impact in {found['no_impact']} of {injected} completed injections"
        print(line)
