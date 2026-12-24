"""What each tool costs, accepts and returns, and how its result reads as evidence.

``anomalous`` is set only when one reading settles it alone (a group without members, a registered index that
is gone). Whether a missing inbox entry is a fault depends on the fan-out mode, so that is left to the skills.
"""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from rootcause.contracts.base import ContractModel
from rootcause.contracts.evidence import EvidenceKind
from rootcause.tools import models as m
from rootcause.tools.budget import CostClass


@dataclass(frozen=True)
class Finding:
    subject: str
    summary: str
    values: dict[str, float | str]
    anomalous: bool = False


@dataclass(frozen=True)
class ToolSpec:
    name: str
    cost: CostClass
    source: str
    kind: EvidenceKind
    args: type[ContractModel]
    result: type[ContractModel]
    describe: Callable[[Any, Any], Finding]
    ttl_seconds: int = 15  # how old a recorded reading may be to pass for the current state


def _yes(value: bool) -> str:
    return "yes" if value else "no"


def _known(**values: object) -> dict[str, float | str]:
    """Drops what was not measured: a missing value must not turn into 0."""
    result: dict[str, float | str] = {}
    for key, value in values.items():
        if value is None:
            continue
        if isinstance(value, bool):
            result[key] = _yes(value)
        elif isinstance(value, int | float):
            result[key] = float(value)
        elif isinstance(value, list):
            result[key] = ",".join(value)
        else:
            result[key] = value.isoformat() if hasattr(value, "isoformat") else str(value)
    return result


def _video(a: m.VideoArgs, d: m.VideoState) -> Finding:
    text = f"status {d.status}" if d.exists else "not in the database"
    values = _known(**dict(d)) if d.exists else {"exists": "no"}
    return Finding(f"video:{a.video_id}", f"video {a.video_id}: {text}", values)


def _relation(a: m.RelationArgs, d: m.FollowRelation) -> Finding:
    verb = "follows" if d.following else "does not follow"
    return Finding(
        f"follow:{a.viewer_id}->{a.author_id}", f"{a.viewer_id} {verb} {a.author_id}", _known(**dict(d))
    )


def _mode(a: m.AuthorArgs, d: m.FanoutModeState) -> Finding:
    text = f"author {a.author_id}: stored mode {d.stored_mode}, cached mode {d.cached_mode}"
    return Finding(f"author:{a.author_id}", text, _known(**dict(d)))


def _timeline(key: str, video: str, d: m.TimelineMembership) -> Finding:
    return Finding(key, f"{key} {'has' if d.present else 'lacks'} video {video}", _known(**dict(d)))


def _pull(a: m.RelationArgs, d: m.PullFollowState) -> Finding:
    key = f"pull_follow:{a.viewer_id}"
    return Finding(key, f"{key} {'has' if d.present else 'lacks'} author {a.author_id}", _known(**dict(d)))


def _likes(a: m.LikeArgs, d: m.LikeConsistency) -> Finding:
    text = (
        f"video {a.video_id}: {d.cached} likes in {d.loaded_shards} loaded shards of Redis,"
        f" {d.stored_in_loaded} of them in MySQL, counter {d.counter}"
    )
    return Finding(f"like:{a.video_id}", text, _known(**dict(d)))


def _compensation(a: m.CompensationArgs, d: m.CompensationStatus) -> Finding:
    text = f"video {a.video_id}: {d.pending} likes wait to be sent again"
    if d.viewer_waits is not None:
        text += f"; that of user {a.viewer_id} {'does' if d.viewer_waits else 'does not'}"
    return Finding(f"like_compensation:{a.video_id}", text, _known(**dict(d)))


def _group(a: m.GroupArgs, d: m.GroupState) -> Finding:
    text = f"{a.group}: {d.members} members, state {d.state}, lag {d.lag}"
    if d.event:
        about = f"video {a.video_id}" if a.video_id else f"the follow of {a.author_id} by {a.viewer_id}"
        state = {
            True: "is still in the queue",
            False: "is not in the queue",
            None: "may be in the queue or not",
        }
        text += f"; the event of {about} {state[d.event_waits]}"
    return Finding(
        a.group,
        text,
        _known(
            members=d.members,
            state=d.state,
            lag=d.lag,
            unread_partitions=d.unread_partitions,
            event_waits=d.event_waits,
        ),
        anomalous=d.members == 0,
    )


def _digests(a: m.TopDigestsArgs, d: m.DigestList) -> Finding:
    values: dict[str, float | str] = {}
    for rank, row in enumerate(d.digests[:3], start=1):
        values |= {
            f"digest_{rank}": row.digest_id,
            f"avg_ms_{rank}": row.total_ms / row.executions if row.executions else 0.0,
            f"rows_examined_{rank}": float(row.rows_examined),
        }
    if d.unknown:
        values["unknown"] = float(len(d.unknown))
    span = "in the window" if a.window else "since the statistics were reset"
    text = f"{len(d.digests)} statements by total latency {span}"
    if rows := [row for row in d.digests if row.executions]:
        most = max(rows, key=lambda row: row.rows_examined)
        each = most.rows_examined / most.executions
        text += f"; most rows: {each:.0f} per run by {most.statement[:80]}"
    return Finding("mysql", text, values)


def _changes(a: m.ChangeLogArgs, d: m.ChangeLog) -> Finding:
    values: dict[str, float | str] = {
        f"change_{number}": f"{change.at.isoformat()} {change.service} {change.kind}: {change.summary}"
        for number, change in enumerate(d.changes, start=1)
    }
    return Finding(
        "change_log", f"{len(d.changes)} changes in the {a.minutes} minutes before this reading", values
    )


def _explain(a: m.ExplainArgs, d: m.ExplainPlan) -> Finding:
    first = d.accesses[0]
    text = f"{first.table}: {first.access_type} on {first.key or 'no index'}"
    return Finding(f"digest:{a.digest_id}", text, _known(**dict(first)))


def _indexes(a: m.TableArgs, d: m.TableIndexes) -> Finding:
    text = f"missing {', '.join(d.missing)}" if d.missing else "all registered indexes present"
    subject = f"{a.table}.{d.missing[0]}" if len(d.missing) == 1 else a.table
    values = {name: ",".join(columns) for name, columns in d.indexes.items()}
    return Finding(subject, f"{a.table}: {text}", values, anomalous=bool(d.missing))


def _series(a: m.RangeArgs, d: m.Series) -> Finding:
    numbers = [sample.value for sample in d.samples]
    return Finding(
        a.target,
        f"{a.metric} of {a.target}: {numbers[0]:g} -> {numbers[-1]:g}",
        _known(metric=a.metric, first=numbers[0], last=numbers[-1], min=min(numbers), max=max(numbers)),
    )


def _logs(a: m.LogArgs, d: m.LogLines) -> Finding:
    counts = Counter((line.level, line.logger, line.pattern) for line in d.lines)
    values: dict[str, float | str] = {"lines": float(len(d.lines)), "patterns": float(len(counts))}
    text = f"{a.service}: {len(d.lines)} warnings and errors stored"
    if counts:
        [((level, logger, pattern), count)] = counts.most_common(1)
        text += f", most often ({count}) {level} {logger.rpartition('.')[2]}: {pattern}"
    return Finding(a.service, text, values)


TOOLS: dict[str, ToolSpec] = {
    spec.name: spec
    for spec in (
        ToolSpec("get_video_state", "cheap", "mysql", "feed_path", m.VideoArgs, m.VideoState, _video),
        ToolSpec(
            "check_follow_relation",
            "cheap",
            "mysql",
            "follow_relation",
            m.RelationArgs,
            m.FollowRelation,
            _relation,
        ),
        ToolSpec(
            "get_fanout_mode", "cheap", "mysql+redis", "feed_path", m.AuthorArgs, m.FanoutModeState, _mode
        ),
        ToolSpec(
            "check_inbox_membership",
            "cheap",
            "redis",
            "feed_path",
            m.InboxArgs,
            m.TimelineMembership,
            lambda a, d: _timeline(f"inbox:{a.viewer_id}", a.video_id, d),
        ),
        ToolSpec(
            "check_outbox_membership",
            "cheap",
            "redis",
            "feed_path",
            m.OutboxArgs,
            m.TimelineMembership,
            lambda a, d: _timeline(f"outbox:{a.author_id}", a.video_id, d),
        ),
        ToolSpec(
            "check_pull_follow", "cheap", "redis", "feed_path", m.RelationArgs, m.PullFollowState, _pull
        ),
        ToolSpec(
            "get_like_consistency",
            "cheap",
            "mysql+redis",
            "like_state",
            m.LikeArgs,
            m.LikeConsistency,
            _likes,
        ),
        ToolSpec(
            "get_compensation_status",
            "cheap",
            "mysql",
            "compensation",
            m.CompensationArgs,
            m.CompensationStatus,
            _compensation,
        ),
        ToolSpec(
            "kafka_group_describe", "cheap", "kafka", "consumer_state", m.GroupArgs, m.GroupState, _group
        ),
        ToolSpec(
            "mysql_top_digests", "normal", "mysql", "slow_query", m.TopDigestsArgs, m.DigestList, _digests, 45
        ),
        ToolSpec(
            "mysql_explain", "heavy", "mysql", "explain_plan", m.ExplainArgs, m.ExplainPlan, _explain, 90
        ),
        ToolSpec(
            "mysql_table_indexes",
            "cheap",
            "mysql",
            "missing_index",
            m.TableArgs,
            m.TableIndexes,
            _indexes,
            45,
        ),
        ToolSpec(
            "change_log", "cheap", "change_log", "change_record", m.ChangeLogArgs, m.ChangeLog, _changes, 45
        ),
        ToolSpec("prom_query_range", "normal", "prometheus", "rate_compare", m.RangeArgs, m.Series, _series),
        ToolSpec("loki_query_range", "normal", "loki", "log_pattern", m.LogArgs, m.LogLines, _logs),
    )
}
