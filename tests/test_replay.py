"""A replay answers what was known at the cutoff, and nothing else. No data source is needed."""

import json
import socket
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from lab import recorder as rec
from lab.experiment import first_look
from rootcause.contracts.base import Budget, ErrorCode, TimeWindow, ToolResult
from rootcause.contracts.incident import Incident, Scope, Subject
from rootcause.contracts.snapshot import SamplingCost, SnapshotReading
from rootcause.tools import models as m
from rootcause.tools import snapshot as store
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.snapshot import Snapshot, SnapshotError
from rootcause.tools.toolbox import Observation, Toolbox

START = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
GROUP, TOPIC = "streamhub-feed-fanout", "video.published"
ASK_GROUP = ("kafka_group_describe", {"group": GROUP})
DIGESTS = ["a" * 64, "b" * 64, "c" * 64]


def at(seconds: float) -> datetime:
    return START + timedelta(seconds=seconds)


def group(members: int) -> dict[str, Any]:
    return m.GroupState(state="STABLE", members=members, partitions=[]).model_dump(mode="json")


def reading(
    tool: str, args: dict[str, Any], observed: float, data: Any = None, **more: Any
) -> SnapshotReading:
    available = at(more.pop("available", observed))
    parsed = TOOLS[tool].args.model_validate(args).model_dump(mode="json")
    return SnapshotReading(
        tool=tool, args=parsed, observed_at=at(observed), available_at=available, data=data, **more
    )


def members(observed: float, count: int, **more: Any) -> SnapshotReading:
    return reading(*ASK_GROUP, observed, group(count), **more)


def span(start: float, end: float) -> dict[str, str]:
    return {"start": at(start).isoformat(), "end": at(end).isoformat()}


def series(start: float, end: float, values: dict[float, float] | None, **more: Any) -> SnapshotReading:
    args = {"metric": "group_lag", "target": GROUP, "window": span(start, end), "step_seconds": 5}
    data = None
    if values is not None:
        samples = [{"at": at(t).isoformat(), "value": value} for t, value in values.items()]
        data = {"metric": "group_lag", "target": GROUP, "samples": samples}
    return reading("prom_query_range", args, end, data, **{"available": end + 2, **more})


INCIDENT = Incident(
    incident_id="i",
    entry="complaint",
    symptom="feed_missing",
    observed_at=at(60),
    subject=Subject(viewer_id="1", author_id="2", video_id="3"),
    context={},
    window=TimeWindow(start=at(30), end=at(60)),
    baseline=TimeWindow(start=at(0), end=at(30)),
    services=[],
    scope_ref="s",
)
SCOPE = Scope(scope_ref="s", environment="lab", viewer_ids={"1"}, author_ids={"2"}, video_ids={"3"})


type Record = Callable[..., Snapshot]


@pytest.fixture
def record(tmp_path: Path) -> Record:
    def write(*readings: SnapshotReading, cutoff: float = 65) -> Snapshot:
        return store.save(
            tmp_path / "recording",
            incident=INCIDENT,
            scope=SCOPE,
            readings=readings,
            as_of=at(cutoff),
            streamhub_commit="c",
            sampling={"t": SamplingCost(period_seconds=5, readings=3, failed=2, total_ms=9, max_ms=4)},
        )

    return write


def ask(backend: ReplayBackend, tool: str, args: dict[str, Any]) -> Observation:
    return backend.run(tool, TOOLS[tool].args.model_validate(args), 5)


def refused(backend: ReplayBackend, tool: str, args: dict[str, Any]) -> ToolFailure:
    with pytest.raises(ToolFailure) as failure:
        ask(backend, tool, args)
    return failure.value


def lag(start: float, end: float, step: int = 5) -> tuple[str, dict[str, Any]]:
    window = span(start, end)
    return "prom_query_range", {
        "metric": "group_lag",
        "target": GROUP,
        "window": window,
        "step_seconds": step,
    }


# ---- the cutoff ----


def test_the_past_reading_is_used_even_if_a_later_one_is_nearer(record: Record) -> None:
    """The example of the plan: at 10:00:18, 10:00:00 counts and 10:00:20 does not."""
    snapshot = record(members(3.5, 1), members(20, 0))
    replay = ReplayBackend(snapshot, as_of=at(18))
    assert ask(replay, *ASK_GROUP).data.members == 1
    assert ask(ReplayBackend(snapshot, as_of=at(20)), *ASK_GROUP).data.members == 0  # the same instant counts


def test_a_reading_that_was_not_available_yet_is_the_future(record: Record) -> None:
    snapshot = record(members(10, 1), members(17, 0, available=19))
    assert ask(ReplayBackend(snapshot, as_of=at(18)), *ASK_GROUP).data.members == 1
    assert ask(ReplayBackend(snapshot, as_of=at(19)), *ASK_GROUP).data.members == 0


def test_of_two_readings_of_one_instant_the_later_answer_wins(record: Record) -> None:
    snapshot = record(members(10, 5, available=12), members(10, 4, available=11))
    assert ask(ReplayBackend(snapshot, as_of=at(12)), *ASK_GROUP).data.members == 5


def test_old_and_absent_readings_are_different_gaps(record: Record) -> None:
    snapshot = record(members(10, 0))
    ttl = TOOLS["kafka_group_describe"].ttl_seconds
    assert ask(ReplayBackend(snapshot, as_of=at(10 + ttl)), *ASK_GROUP).data.members == 0
    assert refused(ReplayBackend(snapshot, as_of=at(11 + ttl)), *ASK_GROUP).code is ErrorCode.STALE_DATA
    assert refused(ReplayBackend(snapshot, as_of=at(9)), *ASK_GROUP).code is ErrorCode.NOT_IN_SNAPSHOT
    other = {"group": "streamhub-feed-follow"}
    assert refused(ReplayBackend(snapshot), "kafka_group_describe", other).code is ErrorCode.NOT_IN_SNAPSHOT


def test_a_recorded_failure_fails_again(record: Record) -> None:
    failed = reading(*ASK_GROUP, 60, error=ErrorCode.TIMEOUT, message="kafka timed out")
    replay = ReplayBackend(record(members(58, 1), failed))
    assert refused(replay, *ASK_GROUP).code is ErrorCode.TIMEOUT  # the older answer does not hide it


def test_the_cutoff_only_moves_back(record: Record) -> None:
    with pytest.raises(ValueError, match="ends before"):
        ReplayBackend(record(members(60, 1)), as_of=at(66))


# ---- metrics ----


def test_a_window_is_cut_from_the_recorded_grid(record: Record) -> None:
    replay = ReplayBackend(record(series(0, 10, {0: 0, 5: 1, 10: 2}), series(15, 25, {15: 3, 20: 4, 25: 5})))
    seen = ask(replay, *lag(-3, 23, 10))
    assert [(s.at, s.value) for s in seen.data.samples] == [(at(0), 0), (at(10), 2), (at(20), 4)]
    inside = ask(replay, *lag(3, 13)).data.samples
    assert [s.at for s in inside] == [at(5), at(10)]  # nothing from before the window
    assert seen.complete and seen.available_at == at(27)


def test_a_missing_sample_is_a_gap_not_the_last_value_and_not_zero(record: Record) -> None:
    replay = ReplayBackend(record(series(0, 20, {0: 7, 5: 7, 20: 9})))
    seen = ask(replay, *lag(0, 20))
    assert [s.value for s in seen.data.samples] == [7, 7, 9] and not seen.complete
    gap = refused(replay, *lag(10, 15))
    assert (gap.code, gap.no_data) == (ErrorCode.SOURCE_UNAVAILABLE, True)  # asked, and there was nothing
    assert refused(replay, *lag(40, 50)).code is ErrorCode.NOT_IN_SNAPSHOT  # nobody asked


def test_metrics_do_not_reach_past_the_cutoff(record: Record) -> None:
    snapshot = record(series(0, 10, {0: 0, 5: 1, 10: 2}), series(15, 25, {15: 3, 20: 4, 25: 5}))
    early = ReplayBackend(snapshot, as_of=at(26))  # the second answer came at 27
    assert not ask(early, *lag(5, 20)).complete
    assert refused(early, *lag(15, 25)).code is ErrorCode.NOT_IN_SNAPSHOT
    assert refused(early, *lag(15, 30)).code is ErrorCode.QUERY_REJECTED


def test_a_later_failure_replaces_an_empty_answer_but_not_a_value(record: Record) -> None:
    empty = series(0, 5, None, error=ErrorCode.SOURCE_UNAVAILABLE, message="none", no_data=True)
    failed = series(0, 15, None, error=ErrorCode.TIMEOUT, message="prometheus timed out")
    replay = ReplayBackend(record(empty, series(10, 10.5, {10: 3}), failed))
    assert refused(replay, *lag(0, 5)).code is ErrorCode.TIMEOUT
    assert [s.value for s in ask(replay, *lag(0, 15)).data.samples] == [3]


def test_a_failed_metric_request_can_be_made_up_for(record: Record) -> None:
    failed = series(0, 10, None, error=ErrorCode.TIMEOUT, message="prometheus timed out")
    snapshot = record(failed, series(0, 15, {0: 1, 5: 2, 10: 3, 15: 4}))
    assert ask(ReplayBackend(snapshot), *lag(0, 15)).complete
    assert refused(ReplayBackend(snapshot, as_of=at(13)), *lag(0, 10)).code is ErrorCode.TIMEOUT


# ---- statement statistics ----


def digests(observed: float, *rows: tuple[str, int, float, float]) -> SnapshotReading:
    stats = [
        m.DigestStat(
            digest_id=digest,
            statement="SELECT ?",
            executions=executions,
            total_ms=ms,
            max_ms=1,
            rows_examined=executions * 10,
            rows_sent=0,
            first_seen=at(first_seen),
        )
        for digest, executions, ms, first_seen in rows
    ]
    return reading(
        "mysql_top_digests", {"limit": 20}, observed, m.DigestList(digests=stats).model_dump(mode="json")
    )


def test_statement_statistics_of_a_window_know_about_resets(record: Record) -> None:
    a, b, c = DIGESTS
    before = digests(29, (a, 100, 900, -500), (b, 10, 5, -500))
    after = digests(58, (a, 3, 1, 40), (b, 30, 45, -500), (c, 2, 1, 50))
    replay = ReplayBackend(record(before, after))
    window = ask(replay, "mysql_top_digests", {"window": span(30, 60)}).data
    assert [(r.digest_id, r.executions, r.total_ms) for r in window.digests] == [(b, 20, 40)]
    assert window.unknown == [a, c]  # a was reset, c is new: neither is 0
    assert (window.covers.start, window.covers.end) == (at(29), at(58))  # and that is what the evidence says
    box = toolbox(replay)
    box.call("mysql_top_digests", {"window": span(30, 60)})
    assert [e.window for e in box.evidence.values()] == [window.covers]
    total = ask(replay, "mysql_top_digests", {"limit": 1}).data
    assert [r.executions for r in total.digests] == [3]
    assert (
        refused(replay, "mysql_top_digests", {"window": span(0, 30)}).code is ErrorCode.NOT_IN_SNAPSHOT
    )  # the start is not known
    short = refused(replay, "mysql_top_digests", {"window": span(30, 40)})
    assert short.code is ErrorCode.NOT_IN_SNAPSHOT


def test_changes_are_cut_at_both_ends(record: Record) -> None:
    changes = [
        {"at": at(t).isoformat(), "service": "s", "kind": "k", "summary": str(t)} for t in (56, 50, -1000)
    ]
    replay = ReplayBackend(record(reading("change_log", {"minutes": 120}, 55, {"changes": changes})))
    seen = ask(replay, "change_log", {"minutes": 5})
    assert [c.summary for c in seen.data.changes] == ["50"]
    assert seen.observed_at == at(55)  # nothing is said about the ten seconds before the cutoff
    assert len(ask(replay, "change_log", {}).data.changes) == 2


# ---- no way back to the live system ----


def toolbox(backend: ReplayBackend) -> Toolbox:
    budget = BudgetMeter(Budget(calls=20, heavy_calls=2, tokens=0, wall_ms=60_000))
    return Toolbox(
        run_id="r",
        scope=SCOPE,
        window=INCIDENT.window,
        baseline=INCIDENT.baseline,
        budget=budget,
        backend=backend,
    )


ARGS: dict[str, dict[str, Any]] = {
    "get_video_state": {"video_id": "3"},
    "check_follow_relation": {"viewer_id": "1", "author_id": "2"},
    "get_fanout_mode": {"author_id": "2"},
    "check_inbox_membership": {"viewer_id": "1", "video_id": "3"},
    "check_outbox_membership": {"author_id": "2", "video_id": "3"},
    "check_pull_follow": {"viewer_id": "1", "author_id": "2"},
    "get_like_consistency": {"video_id": "3", "viewer_id": "1"},
    "get_compensation_status": {"video_id": "3"},
    "kafka_group_describe": {"group": GROUP},
    "mysql_top_digests": {},
    "mysql_explain": {"digest_id": DIGESTS[0]},
    "mysql_table_indexes": {"table": "user_follow"},
    "change_log": {},
    "prom_query_range": lag(30, 60)[1],
    "loki_query_range": {"service": "streamhub-api", "window": span(30, 60)},
}


def test_what_was_not_recorded_is_never_fetched(record: Record, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_: Any, **__: Any) -> None:
        raise AssertionError("a replay opened a connection")

    monkeypatch.setattr(socket, "socket", refuse)
    assert ARGS.keys() == TOOLS.keys()
    box = toolbox(ReplayBackend(record()))
    for tool, args in ARGS.items():
        result: ToolResult[Any] = box.call(tool, args)
        assert result.source == "replay" and result.error.code is ErrorCode.NOT_IN_SNAPSHOT, tool
        gap = box.evidence[result.evidence_ids[0]]
        assert gap.kind == "source_unavailable" and gap.available_at == at(65)  # not the time of the replay
        assert gap.values == {"error": "E_NOT_IN_SNAPSHOT", "source_answered": "no"}


def test_a_source_can_be_masked_without_touching_the_recording(record: Record) -> None:
    snapshot = record(members(60, 1), series(30, 60, {30: 1, 60: 2}))
    box = toolbox(ReplayBackend(snapshot, unavailable={"prometheus"}))
    assert box.call("prom_query_range", ARGS["prom_query_range"]).error.code is ErrorCode.SOURCE_UNAVAILABLE
    assert box.call(*ASK_GROUP).ok
    assert toolbox(ReplayBackend(snapshot)).call("prom_query_range", ARGS["prom_query_range"]).ok
    redis = ReplayBackend(snapshot, unavailable={"redis"})  # one of the two sources of the fan-out mode
    assert refused(redis, "get_fanout_mode", {"author_id": "2"}).code is ErrorCode.SOURCE_UNAVAILABLE
    with pytest.raises(ValueError, match="unknown sources: tempo"):
        ReplayBackend(snapshot, unavailable={"tempo"})


def test_the_same_question_gives_the_same_evidence(record: Record) -> None:
    snapshot = record(members(60, 0))
    first, second = (toolbox(ReplayBackend(snapshot)).call(*ASK_GROUP).evidence_ids for _ in range(2))
    assert first == second


# ---- files ----


def test_a_recording_is_written_once_and_checked(record: Record, tmp_path: Path) -> None:
    folder = tmp_path / "recording"
    snapshot = record(members(60, 1))
    assert store.load(folder) == snapshot
    assert snapshot.incident.snapshot_id == snapshot.manifest.snapshot_id
    with pytest.raises(FileExistsError):
        record(members(60, 2))
    for name, old, new in (
        (store.READINGS, b"2026", b"2025"),
        (store.INCIDENT, b"2026", b"2025"),
        (store.MANIFEST, b"2026", b"2025"),
        (store.MANIFEST, b'"failed": 2', b'"failed": 0'),
    ):
        original = (folder / name).read_bytes()
        assert old in original
        (folder / name).chmod(0o644)
        (folder / name).write_bytes(original.replace(old, new))
        with pytest.raises(SnapshotError, match="was changed"):
            store.load(folder)
        (folder / name).write_bytes(original)
    (folder / store.MANIFEST).unlink()
    with pytest.raises(SnapshotError, match="incomplete"):
        store.load(folder)


def test_nothing_later_than_the_cutoff_is_stored(record: Record, tmp_path: Path) -> None:
    with pytest.raises(SnapshotError, match="later than the cutoff"):
        record(members(60, 1), members(64, 0, available=66))
    assert not (tmp_path / "recording").exists()


# ---- the recorder ----


class FakeLive:
    source = "live"
    snapshot_id = None

    def __init__(self) -> None:
        self.fail_series = 0
        self.explained: list[str] = []

    def now(self) -> datetime:
        return datetime.now(UTC)

    def run(self, tool: str, args: Any, timeout: float) -> Observation:
        seen = datetime.now(UTC)
        if tool == "prom_query_range":
            if self.fail_series:
                self.fail_series -= 1
                raise ToolFailure(ErrorCode.TIMEOUT, "prometheus timed out")
            count = int((args.window.end - args.window.start).total_seconds()) // 5 + 1
            instants = [args.window.start + timedelta(seconds=5 * i) for i in range(count)]
            samples = [m.Sample(at=i, value=i.timestamp()) for i in instants]
            return Observation(
                m.Series(metric=args.metric, target=args.target, samples=samples), instants[-1], seen
            )
        if tool == "loki_query_range":
            return Observation(
                m.LogLines(service=args.service, lines=[], collected_until=args.window.end),
                args.window.end,
                seen,
            )
        if tool == "kafka_group_describe":
            data: Any = m.GroupState(state="STABLE", members=1, partitions=[])
        elif tool == "mysql_top_digests":
            data = m.DigestList.model_validate(digests(0, (DIGESTS[0], 1, 1, 0)).data)
        elif tool == "get_video_state":
            data = m.VideoState(exists=True)
        else:
            self.explained += [args.digest_id] if tool == "mysql_explain" else []
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "refused")
        return Observation(data, seen, seen)


def test_a_recording_answers_like_the_live_system(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(rec, "snapshot_dir", lambda: tmp_path)
    monkeypatch.setattr(rec, "TICK", 0.05)
    monkeypatch.setattr(rec, "SETTLED", 0)
    live, late = FakeLive(), Subject(viewer_id="7", author_id="8", video_id="9")
    live.fail_series = 3
    started = rec.on_grid(datetime.now(UTC))
    with rec.Recorder(live, lambda: [late]) as recorder:
        while len(recorder.readings) < 150:
            assert recorder.broken is None
        assert recorder.watched == [late]
        complaint, end, as_of = recorder.cut()
        written = recorder.save(
            "i",
            complaint=complaint,
            context=INCIDENT.context,
            baseline=TimeWindow(start=started - timedelta(seconds=60), end=started - timedelta(seconds=30)),
            window=TimeWindow(start=started - timedelta(seconds=30), end=max(end, started)),
            as_of=as_of,
        )
    assert written.scope.video_ids == {"9"} and written.incident.subject == late
    replay = ReplayBackend(written)
    assert ask(replay, "get_video_state", {"video_id": "9"}).data.exists
    assert live.explained and set(live.explained) == {DIGESTS[0]}
    assert written.manifest.sampling["prom_query_range"].failed == 3
    args = {"metric": "service_up", "target": "streamhub-api", "window": {"start": end, "end": as_of}}
    assert ask(replay, "prom_query_range", args).data.samples[0].value == end.timestamp()
    differing = [c for c in rec.compare(written, live) if c["differs_in"] and c["tool"] not in rec.STRETCHES]
    assert differing == []


def test_after_a_failure_the_whole_stretch_is_asked_for_again() -> None:
    live = FakeLive()
    recorder = rec.Recorder(live, lambda: [])
    recorder._series_from["group_lag", "streamhub-feed-fanout"] = at(0)
    asked = []
    for until, fails in ((5, False), (10, True), (15, True), (20, False)):
        live.fail_series = int(fails)
        recorder._read_series("group_lag", "streamhub-feed-fanout", at(until))
        window = recorder.readings[-1].args["window"]
        asked.append(
            tuple((datetime.fromisoformat(window[k]) - at(0)).total_seconds() for k in ("start", "end"))
        )
    assert asked == [(0, 5), (5, 10), (5, 15), (5, 20)]


def test_the_complaint_is_about_something_that_was_watched() -> None:
    first, second, third = (Subject(viewer_id="7", author_id="8", video_id=str(i)) for i in (1, 2, 3))
    candidates = [first, second]
    recorder = rec.Recorder(FakeLive(), lambda: candidates)
    recorder._choose()
    assert recorder.watched == [second, first]
    candidates[:] = [first, third]  # the second one arrived after all
    recorder._choose()
    assert recorder.watched == [first, third]
    candidates.clear()
    recorder._choose()
    assert recorder.watched == []


def test_a_recording_of_a_dead_source_is_noticed(record: Record) -> None:
    """Every question was asked, and prometheus had nothing: no reason to call that a scene."""
    empty = series(0, 60, None, error=ErrorCode.SOURCE_UNAVAILABLE, message="no samples", no_data=True)
    missing = rec.gaps(
        record(empty, members(60, 1), digests(0, (DIGESTS[0], 1, 1, -9)), digests(29, (DIGESTS[0], 2, 2, -9)))
    )
    assert "mysql_top_digests: no follower query in the baseline" in missing
    assert "prom_query_range group_lag: E_SOURCE_UNAVAILABLE" in missing
    assert not any(gap.startswith("kafka_group_describe") for gap in missing)


def test_a_follower_query_without_a_history_is_noticed(record: Record) -> None:
    page = digests(0, (DIGESTS[0], 9, 9, -9)).data["digests"][0] | {"statement": rec.FOLLOWER_PAGE}
    totals = ((0, 9, -9), (29, 20, -9), (59, 1, 40))  # reset at 40
    rows = [
        reading(
            "mysql_top_digests",
            {"limit": 20},
            t,
            {
                "digests": [
                    page | {"executions": n, "rows_examined": n * 10, "first_seen": at(first).isoformat()}
                ]
            },
        )
        for t, n, first in totals
    ]
    explain = {"digest_id": DIGESTS[0]}
    access = {"table": "t", "access_type": "ALL", "key": None, "possible_keys": []}
    unknown = {"rows_examined_per_scan": None, "filtered_percent": None}
    old = reading("mysql_explain", explain, 20, explain | {"accesses": [access | unknown]})
    missing = rec.gaps(record(old, *rows))
    assert "mysql_top_digests: the follower query is unknown in the window" in missing
    assert "mysql_explain: no plan of the follower query from the window" in missing


@pytest.mark.parametrize(("second", "noticed"), [(59, True), (1, False)])
def test_a_source_that_was_unreachable_at_the_cutoff_is_noticed(
    record: Record, second: float, noticed: bool
) -> None:
    """The early failure is stale by then: the replay says so, whatever the reason was."""
    call = ("get_video_state", {"video_id": "4"})
    lost = reading(*call, second, error=ErrorCode.SOURCE_UNAVAILABLE, message="mysql is unavailable")
    missing = rec.gaps(record(members(60, 1), lost))
    assert ("get_video_state: the source was unreachable at the cutoff" in missing) == noticed


def scraped(metric: str, target: str, start: int, end: int, lost: int | None = None) -> SnapshotReading:
    """Of two answers, the narrower one came in later."""
    args = {"metric": metric, "target": target, "window": span(start, end), "step_seconds": 5}
    samples = [{"at": at(t).isoformat(), "value": 1} for t in range(start, end + 1, 5) if t != lost]
    data = {"metric": metric, "target": target, "samples": samples}
    return reading("prom_query_range", args, end, data, available=end + 2 + start / 100)


def like(observed: float, stored: bool | None) -> SnapshotReading:
    """None: the question failed."""
    args = {"video_id": "3", "viewer_id": "1"}
    if stored is None:
        return reading("get_like_consistency", args, observed, error=ErrorCode.TIMEOUT, message="slow")
    known = m.LikeConsistency(
        loaded_shards=1,
        cached=1,
        stored_in_loaded=0,
        stored=0,
        counter=None,
        viewer_cached=True,
        viewer_stored=stored,
    )
    return reading("get_like_consistency", args, observed, known.model_dump(mode="json"))


@pytest.mark.parametrize("next_try", [True, None])
def test_the_first_look_knows_the_like_from_redis_only(record: Record, next_try: bool | None) -> None:
    others = [
        reading("get_video_state", {"video_id": "3"}, 50, {"exists": True}),
        reading("get_compensation_status", {"video_id": "3", "viewer_id": "1"}, 50.2, {"pending": 0}),
        reading("kafka_group_describe", {"group": rec.LIKE_GROUP}, 50, group(0)),
        reading("change_log", {"minutes": 120}, 50, {"changes": []}),
    ]
    looks = [like(50, False), like(55, next_try), like(60, True)]
    metrics = [scraped(*series, 30, 45) for series in rec.LIKE_METRICS]
    snapshot = record(*others, *looks, *metrics)
    first = first_look(snapshot, at(51).timestamp())
    assert first == at(50.2)  # as soon as everything is in
    # Stored before that, or too shortly after it to be sure: the wait was over.
    assert first_look(snapshot, at(50.6).timestamp()) is None

    # Without the metrics there is nothing to diagnose, nor if a later answer took one of them back.
    holed = scraped(*rec.LIKE_METRICS[0], 35, 45, lost=40)
    for some in (metrics[1:], [*metrics, holed]):
        lacking = replace(snapshot, readings=(*others, *looks, *some))
        assert first_look(lacking, at(51).timestamp()) is None
    early, late = (ReplayBackend(snapshot, as_of=moment) for moment in (first, at(60)))
    question = ("get_like_consistency", {"video_id": "3", "viewer_id": "1"})
    assert not ask(early, *question).data.viewer_stored and ask(late, *question).data.viewer_stored


@pytest.mark.parametrize("likes", [(True, True), (None, True), (False,), (False, None, False), (False, True)])
def test_no_first_look_without_a_waiting_like_and_everything_else(
    record: Record, likes: tuple[bool | None, ...]
) -> None:
    """In the last case only the other answers are missing."""
    snapshot = record(*(like(20 + 5 * i, stored) for i, stored in enumerate(likes)))
    assert first_look(snapshot, at(60).timestamp()) is None


def test_a_broken_recorder_does_not_end_as_a_recording() -> None:
    def fail() -> list[Subject]:
        raise KeyError("no traffic")

    with rec.Recorder(FakeLive(), fail) as recorder, pytest.raises(RuntimeError, match="no traffic"):
        recorder._thread.join()
        recorder.cut(INCIDENT.subject)


def test_the_recorder_asks_for_an_event_as_soon_as_it_knows_its_time() -> None:
    who, other = Subject(viewer_id="7", author_id="8", video_id="9"), Subject(viewer_id="7", author_id="6")
    video = {"exists": True, "published_at": at(1).isoformat()}
    about = {"viewer_id": "7", "author_id": "8"}
    follow = reading("check_follow_relation", about, 3, {"following": True, "since": at(0).isoformat()})
    known = [
        reading("get_video_state", {"video_id": "9"}, 2, video),
        follow,
        reading("check_follow_relation", about | {"author_id": "6"}, 4, {"following": False, "since": None}),
        reading("get_video_state", {"video_id": "9"}, 5, error=ErrorCode.TIMEOUT, message="slow"),
    ]
    assert rec.event_questions(who, []) == []
    published, followed = rec.event_questions(who, known)
    assert published[1] == {"group": GROUP, "video_id": "9", "since": video["published_at"]}
    assert followed[1] == {
        "group": "streamhub-feed-follow",
        "viewer_id": "7",
        "author_id": "8",
        "since": follow.data["since"],
    }
    assert rec.event_questions(other.model_copy(update={"video_id": "5"}), known) == []


def test_a_recording_from_before_an_argument_existed_still_answers(record: Record) -> None:
    old = members(60, 1)
    old = old.model_copy(update={"args": {"group": GROUP}})
    replay = ReplayBackend(record(old))
    assert ask(replay, *ASK_GROUP).data.members == 1
    about = {"group": GROUP, "video_id": "3", "since": at(0).isoformat()}
    assert refused(replay, "kafka_group_describe", about).code is ErrorCode.NOT_IN_SNAPSHOT


def test_the_recorder_asks_the_same_in_every_scenario() -> None:
    """Every tool is covered, and nothing depends on what was injected."""
    own = [call for path in ("feed", "likes") for call in rec.questions(INCIDENT.subject, path)]
    asked = {tool for tool, _ in [*rec.STANDING, *own]}
    assert asked | {"mysql_explain", *rec.STRETCHES} == TOOLS.keys()
    assert json.loads(json.dumps(rec.STANDING))  # plain values only
