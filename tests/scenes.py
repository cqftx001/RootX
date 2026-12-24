"""Small recordings written by hand, one for each scenario of the prototype."""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from eval.cases import Case
from eval.facts import FOLLOW_GROUP, FOLLOWER_PAGE, GROUP, LIKE_GROUP, TOPIC, WORKER
from eval.samples import Sample, expected
from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import Incident, Scope, Subject
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import snapshot as store
from rootcause.tools.registry import TOOLS

type Make = Callable[..., Sample]

START = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
CUTOFF = 62
PAGE, OTHER = "a" * 64, "b" * 64
WHO = {"viewer_id": "1", "author_id": "2"}
INDEX = ("mysql.missing_index", "user_follow.idx_followers")
CAUSES = {
    "missing_index": INDEX,
    "worker_down": ("kafka.consumer_down", WORKER),
    "publish_surge": ("traffic.surge", TOPIC),
    "pull_relation_gap": ("feed.pull_relation_gap", "pull_follow"),
}
FANOUT = [scenario for scenario in CAUSES if scenario != "pull_relation_gap"]
TWO = "index_then_worker"  # the only scenario with two causes


def at(seconds: float) -> datetime:
    return START + timedelta(seconds=seconds)


def reading(tool: str, args: dict[str, Any], seconds: float, data: dict[str, Any]) -> SnapshotReading:
    parsed = TOOLS[tool].args.model_validate(args).model_dump(mode="json")
    return SnapshotReading(
        tool=tool, args=parsed, observed_at=at(seconds), available_at=at(seconds), data=data
    )


def series(metric: str, target: str, before: float, after: float) -> SnapshotReading:
    window = {"start": at(0).isoformat(), "end": at(60).isoformat()}
    args = {"metric": metric, "target": target, "window": window, "step_seconds": 5}
    rising = metric == "group_lag"
    samples = [
        {"at": at(t).isoformat(), "value": before if t <= 30 else after * (t if rising else 1)}
        for t in range(0, 61, 5)
    ]
    return reading("prom_query_range", args, 61, {"metric": metric, "target": target, "samples": samples})


def statements(seconds: float, pages: int, rows: int) -> SnapshotReading:
    def row(digest: str, statement: str, executions: int, examined: int) -> dict[str, Any]:
        counters = {"executions": executions, "total_ms": examined / 1000, "max_ms": 1, "rows_sent": 1}
        first = at(-900).isoformat()
        text = {"digest_id": digest, "statement": statement, "first_seen": first}
        return text | counters | {"rows_examined": examined}

    rows_seen = [
        row(PAGE, FOLLOWER_PAGE, pages, rows),
        row(OTHER, "SELECT `followee_id` FROM `user_follow` WHERE `follower_id` = ?", 9, 9),
    ]
    return reading("mysql_top_digests", {"limit": 20}, seconds, {"digests": rows_seen})


def plan(digest: str, key: str | None) -> SnapshotReading:
    access = {"table": "user_follow", "access_type": "ref", "key": key, "possible_keys": []}
    unknown = {"rows_examined_per_scan": None, "filtered_percent": None}
    data = {"digest_id": digest, "accesses": [access | unknown]}
    return reading("mysql_explain", {"digest_id": digest}, 59, data)


PUBLISHED, FOLLOWED = 40, -900


def fan_out(
    members: int,
    lag: int,
    first: int = 90,
    later: int = 100,
    seconds: float = 60,
    published: float = PUBLISHED,
) -> list[SnapshotReading]:
    """The group by itself, and with the place of the video, sent as message ``first`` or later."""
    state = group(members, queued(lag))
    event = {"partition": 0, "first": first, "later": later}
    about = {"group": GROUP, "video_id": "3", "since": at(published).isoformat()}
    return [
        reading("kafka_group_describe", {"group": GROUP}, seconds, state),
        reading("kafka_group_describe", about, seconds, state | {"event": event}),
    ]


def follow_seen(lag: int = 0) -> SnapshotReading:
    about = {"group": FOLLOW_GROUP, "viewer_id": "1", "author_id": "2", "since": at(FOLLOWED).isoformat()}
    event = {"partition": 0, "first": 10, "later": 12}
    return reading("kafka_group_describe", about, 60, group(1, queued(lag)) | {"event": event})


def followed(since: float = FOLLOWED, unsent: int | None = 0) -> SnapshotReading:
    data = {"following": True, "since": at(since).isoformat(), "events_unsent": unsent}
    return reading("check_follow_relation", WHO, 60, data)


def changed(*seconds: float) -> SnapshotReading:
    """Entries that explain nothing."""
    entry = {"service": "streamhub-web", "kind": "deploy", "summary": "static files"}
    return reading(
        "change_log", {"minutes": 120}, 55, {"changes": [entry | {"at": at(s).isoformat()} for s in seconds]}
    )


def scene(scenario: str) -> list[SnapshotReading]:
    gone, down = scenario in ("missing_index", TWO), scenario in ("worker_down", TWO)
    lost = scenario == "pull_relation_gap"
    surge, pull = scenario == "publish_surge", lost or scenario == "pull_author"
    who = WHO
    primary = {"PRIMARY": ["follower_id", "followee_id"]}
    indexes = {"idx_followers": ["followee_id", "follower_id"]}
    late = gone or down or surge
    there = not (late or pull)
    timeline = {"size": 1, "published_at": None}
    video = {
        "exists": True,
        "author_id": "2",
        "status": "PUBLISHED",
        "published_at": at(PUBLISHED).isoformat(),
    }
    return [
        reading("get_video_state", {"video_id": "3"}, 60, video),
        followed(),
        reading("get_fanout_mode", {"author_id": "2"}, 60, author_mode("PULL" if pull else "PUSH")),
        reading(
            "check_inbox_membership", {"viewer_id": "1", "video_id": "3"}, 60, timeline | {"present": there}
        ),
        reading("check_pull_follow", who, 60, {"present": pull and not lost, "size": 1}),
        reading(
            "check_outbox_membership", {"author_id": "2", "video_id": "3"}, 60, timeline | {"present": pull}
        ),
        *fan_out(0 if down else 1, 60 if late else 0),
        follow_seen(),
        reading(
            "mysql_table_indexes",
            {"table": "user_follow"},
            60,
            {
                "table": "user_follow",
                "indexes": primary if gone else primary | indexes,
                "missing": ["idx_followers"] if gone else [],
            },
        ),
        plan(PAGE, "PRIMARY" if gone else "idx_followers"),
        plan(OTHER, "PRIMARY"),
        statements(-1, 100, 50_000),
        statements(29, 200, 100_000),
        statements(59, 300, 100_000 + (40_000_000 if gone else 50_000)),
        series("produce_rate", TOPIC, 5, 50 if surge else 5),
        series("consume_rate", GROUP, 5, 0 if down else 2 if gone else 6 if surge else 5),
        series("group_lag", GROUP, 0, 1 if late else 0),
        series("group_members", GROUP, 1, 0 if down else 1),
        series("group_lag", LIKE_GROUP, 0, 0),
        series("group_members", LIKE_GROUP, 1, 0 if down else 1),
        series("service_up", WORKER, 1, 0 if down else 1),
        changed(-600),
    ]


LIKE_CAUSES = {
    "like_dispatch_pending": ("like.dispatch_pending", "interaction.like"),
    "like_worker_down": ("kafka.consumer_down", WORKER),
}
LIKE_VERDICTS = {"like_on_its_way": "observing", "like_stored": "normal"}


def likes(stored: int = 4, viewer_stored: bool | None = False, **changes: Any) -> SnapshotReading:
    """Ten likes in Redis, with that of the viewer among them."""
    counts = {"loaded_shards": 7, "cached": 10, "stored_in_loaded": stored, "stored": stored}
    viewer = {"viewer_cached": True, "viewer_stored": viewer_stored}
    data = counts | {"counter": stored} | viewer | changes
    return reading("get_like_consistency", {"video_id": "3", "viewer_id": "1"}, 60, data)


def waiting(pending: int, since: float = 35, own: bool = True) -> SnapshotReading:
    """``own``: that of the viewer is among them, and the oldest."""
    own = own and pending > 0
    oldest = at(since).isoformat()
    data = {"pending": pending, "oldest_at": oldest if pending else None}
    data |= {"viewer_waits": own, "viewer_since": oldest if own else None}
    return reading("get_compensation_status", {"video_id": "3", "viewer_id": "1"}, 60, data)


def writers(members: int, lag: int = 0) -> SnapshotReading:
    return reading("kafka_group_describe", {"group": LIKE_GROUP}, 60, group(members, queued(lag)))


def like_scene(scenario: str) -> list[SnapshotReading]:
    refused, down = scenario == "like_dispatch_pending", scenario == "like_worker_down"
    video = {"exists": True, "author_id": "2", "status": "PUBLISHED", "published_at": at(-60).isoformat()}
    return [
        reading("get_video_state", {"video_id": "3"}, 60, video),
        likes(10, True) if scenario == "like_stored" else likes(),
        waiting(6 if refused else 0),
        writers(0, 50) if down else writers(1),
        series("service_up", WORKER, 1, 0 if down else 1),
        series("group_lag", LIKE_GROUP, 0, 1 if down else 0),
        series("group_members", LIKE_GROUP, 1, 0 if down else 1),
        series("group_lag", GROUP, 0, 0),
        series("group_members", GROUP, 1, 0 if down else 1),
        changed(-600),
    ]


def logged(
    service: str, *lines: tuple[float, str, str], start: float = 0, end: float = 60, **more: Any
) -> SnapshotReading:
    """Each line: when, level and pattern."""
    window = {"start": at(start).isoformat(), "end": at(end).isoformat()}
    entries = [
        {"at": at(t).isoformat(), "level": level, "logger": "com.streamhub.Any", "pattern": pattern}
        for t, level, pattern in lines
    ]
    data = {"service": service, "lines": entries[::-1], "collected_until": at(end).isoformat()}
    return reading("loki_query_range", {"service": service, "window": window}, 61, data).model_copy(
        update=more
    )


def record_like(tmp_path: Path, scenario: str, *replaced: SnapshotReading, **case: Any) -> Sample:
    """``replaced`` readings take the place of those that answer the same question."""

    def question(r: SnapshotReading) -> tuple[Any, ...]:
        return r.tool, *(r.args.get(name) for name in ("metric", "target", "group"))

    new = {question(r) for r in replaced}
    kept = [r for r in like_scene(scenario) if question(r) not in new]
    sample = record(tmp_path, scenario, [*kept, *replaced], symptom="like_gap", **case)
    causes = frozenset({LIKE_CAUSES[scenario]} if scenario in LIKE_CAUSES else ())
    return replace(sample, truth=expected(sample.case, LIKE_VERDICTS.get(scenario, "fault"), causes))


def author_mode(mode: str) -> dict[str, Any]:
    return {"stored_mode": mode, "cached_mode": mode, "upgrade_requested": False, "follower_count": 9}


def queued(lag: int) -> list[dict[str, int]]:
    return [{"partition": 0, "start": 0, "end": 100, "committed": 100 - lag}]


def group(members: int, partitions: list[dict[str, int]] | None = None) -> dict[str, Any]:
    state = "STABLE" if members else "EMPTY"
    return {"state": state, "members": members, "partitions": partitions or []}


def record(
    tmp_path: Path,
    scenario: str,
    readings: list[SnapshotReading] | None = None,
    cursor: str | None = None,
    symptom: Any = "feed_missing",
    logs: bool = True,
    **case: Any,
) -> Sample:
    readings = scene(scenario) if readings is None else readings
    if logs:
        told = {r.args["service"] for r in readings if r.tool == "loki_query_range"}
        readings = [
            *readings,
            *(logged(service) for service in ("streamhub-api", WORKER) if service not in told),
        ]
    recorded = store.save(
        tmp_path / f"{len(list(tmp_path.iterdir()))}",
        incident=Incident(
            incident_id="i",
            entry="complaint",
            symptom=symptom,
            observed_at=at(60),
            subject=Subject(viewer_id="1", author_id="2", video_id="3"),
            context={"refresh": cursor is None, "cursor": cursor},
            window=TimeWindow(start=at(30), end=at(60)),
            baseline=TimeWindow(start=at(0), end=at(29.5)),
            services=[],
            scope_ref="s",
        ),
        scope=Scope(
            scope_ref="s", environment="lab", viewer_ids={"1"}, author_ids={"2", "4"}, video_ids={"3"}
        ),
        readings=readings,
        as_of=at(CUTOFF),
        streamhub_commit="c",
        sampling={},
    )
    both = {CAUSES["missing_index"], CAUSES["worker_down"]}
    causes = frozenset(both if scenario == TWO else {CAUSES[scenario]} if scenario in CAUSES else ())
    registered = Case("T-1", scenario, **case)
    return Sample(registered, recorded, expected(registered, "fault" if causes else "normal", causes))
