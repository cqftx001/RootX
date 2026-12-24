"""Answers tool calls from the running lab, through accounts that cannot write."""

import json
import math
import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import pymysql
from confluent_kafka import ConsumerGroupTopicPartitions as GroupPartitions
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from pymysql.cursors import DictCursor
from redis.backoff import NoBackoff
from redis.cluster import RedisCluster
from redis.exceptions import NoPermissionError, RedisClusterException, RedisError
from redis.exceptions import TimeoutError as RedisTimeout
from redis.retry import Retry

from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import ErrorCode
from rootcause.resources import INVENTORY, redis_keys
from rootcause.tools import logs
from rootcause.tools import models as m
from rootcause.tools.errors import ToolFailure
from rootcause.tools.history import StatementHistory
from rootcause.tools.partitions import partition_of
from rootcause.tools.registry import TOOLS
from rootcause.tools.toolbox import Observation

SCHEMA = "streamhub"
_CLOCK_SKEW = timedelta(seconds=5)
_MAX_CHANGES = 50

# Offsets are gauges that can go back (an offset reset, a recreated topic). rate() would read that as traffic
# and delta() as negative traffic, so a window with a step back has no rate at all: a gap, not a number.
# The exporter reports -1 for "never committed". StreamHub's groups then start at the oldest message.
_END = 'kafka_topic_partition_current_offset{{topic="{t}"}}'
_OLDEST = 'kafka_topic_partition_oldest_offset{{topic="{t}"}}'
_COMMITTED = 'kafka_consumergroup_current_offset{{consumergroup="{g}",topic="{t}"}}'
_POSITION = f"(({_COMMITTED} > on(partition) {_OLDEST}) or on(partition) {_OLDEST})"
# The exporter drops a partition whose offset it could not read. That is a gap, not a backlog.
_SOME_UNREAD = f"count({_END}) != count({_COMMITTED}) or absent({_COMMITTED})"
_PROMQL = {
    "produce_rate": f"sum(delta({_END}[30s])) / 30 unless sum(resets({_END}[30s])) > 0",
    "consume_rate": (
        f"sum(delta(clamp_min({_COMMITTED}, 0)[30s:5s])) / 30 unless sum(resets({_COMMITTED}[30s:5s])) > 0"
    ),
    "group_lag": f"sum(clamp_min({_END} - on(partition) {_POSITION}, 0)) unless on() ({_SOME_UNREAD})",
    "group_members": 'max(kafka_consumergroup_members{{consumergroup="{g}"}})',
    "service_up": 'min(up{{service="{g}"}})',
}


def promql(metric: str, target: str) -> str:
    """``target`` is a registered name, so it cannot close the quotes."""
    return _PROMQL[metric].format(g=target, t=INVENTORY.consumer_groups.get(target, target))


def _utc(value: datetime | None) -> datetime | None:
    return value.replace(tzinfo=UTC) if value else None


def _nanos(at: datetime) -> int:
    return (at - datetime.fromtimestamp(0, UTC)) // timedelta(microseconds=1) * 1000


def _from_nanos(at: str | int) -> datetime:
    return datetime.fromtimestamp(0, UTC) + timedelta(microseconds=int(at) // 1000)


def _from_millis(score: float) -> datetime:
    return datetime.fromtimestamp(score / 1000, UTC)


class LiveBackend:
    source: Literal["live"] = "live"
    snapshot_id = None

    def __init__(self, settings: ReadOnlySettings) -> None:
        self._settings = settings
        file = settings.statement_history
        self._history = StatementHistory(file) if file else None
        # Kept open: under load the machine can run out of ports, and then only the agent would go blind.
        limits = httpx.Limits(max_keepalive_connections=8, keepalive_expiry=60)
        self._http = httpx.Client(limits=limits)

    def now(self) -> datetime:
        return datetime.now(UTC)

    def run(self, tool: str, args: Any, timeout: float) -> Observation:
        if isinstance(args, m.TopDigestsArgs) and args.window and self._history:
            # MySQL itself only has the totals of this moment.
            history = self._history
            return _by_deadline(lambda: history.window(args), timeout)
        observed_at = datetime.now(UTC)
        call = _Call(self._settings, self._http, min(timeout, self._settings.timeout_seconds))
        try:
            data = _by_deadline(lambda: call.answer(tool, args), call.left())
            call.left()  # an answer after the deadline does not count
        except pymysql.MySQLError as error:
            raise _mysql_failure(error) from None
        except RedisTimeout:
            raise ToolFailure(ErrorCode.TIMEOUT, "redis timed out") from None
        except NoPermissionError:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "redis refused the command") from None
        except (RedisError, RedisClusterException):  # the second one is not a RedisError
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "redis is unavailable") from None
        except KafkaException as error:
            raise _kafka_failure(error) from None
        except httpx.TimeoutException:
            raise ToolFailure(ErrorCode.TIMEOUT, f"{TOOLS[tool].source} timed out") from None
        except httpx.HTTPError:
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, f"{TOOLS[tool].source} is unavailable") from None
        except (LookupError, ValueError, TypeError):  # not the documented shape
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "the source gave an unexpected answer") from None
        complete = True
        if isinstance(data, m.Series):
            observed_at = data.samples[-1].at
            complete = len(data.samples) == len(args.instants)
        elif isinstance(data, m.LogLines):
            complete = len(data.lines) < args.limit and data.collected_until == args.window.end
            observed_at = data.collected_until
        elif isinstance(data, m.ChangeLog):
            complete = len(data.changes) < _MAX_CHANGES
        available_at = max(observed_at, datetime.now(UTC))
        return Observation(data, observed_at=observed_at, available_at=available_at, complete=complete)


def _by_deadline(ask: Callable[[], Any], seconds: float) -> Any:
    """Gives up waiting in time. The clients apply their limits to each step by itself, to connecting, to the
    login and to every read, so a source that is slow in all of them takes a multiple. The thread that is left
    behind ends with them."""
    answer: list[Any] = []
    failure: list[BaseException] = []

    def work() -> None:
        try:
            answer.append(ask())
        except BaseException as error:  # raised again below
            failure.append(error)

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    thread.join(seconds)
    if failure:
        raise failure[0]
    if not answer:
        raise ToolFailure(ErrorCode.TIMEOUT, "the source took too long")
    return answer[0]


class _Call:
    """One tool call. All its requests share one deadline, and no client retries on its own."""

    def __init__(self, settings: ReadOnlySettings, http: httpx.Client, timeout: float) -> None:
        self._settings = settings
        self._http = http
        self._deadline = time.monotonic() + timeout

    def answer(self, tool: str, args: Any) -> Any:
        tools: dict[str, Callable[[Any], Any]] = {
            "get_video_state": self._video_state,
            "check_follow_relation": self._follow_relation,
            "get_fanout_mode": self._fanout_mode,
            "check_inbox_membership": lambda a: self._membership(redis_keys.inbox(a.viewer_id), a.video_id),
            "check_outbox_membership": lambda a: self._membership(redis_keys.outbox(a.author_id), a.video_id),
            "check_pull_follow": self._pull_follow,
            "get_like_consistency": self._like_consistency,
            "get_compensation_status": self._compensation,
            "kafka_group_describe": self._group,
            "mysql_top_digests": self._top_digests,
            "mysql_explain": self._explain,
            "mysql_table_indexes": self._table_indexes,
            "change_log": self._change_log,
            "prom_query_range": self._range,
            "loki_query_range": self._logs,
        }
        return tools[tool](args)

    def left(self) -> float:
        left = self._deadline - time.monotonic()
        if left <= 0.001:
            raise ToolFailure(ErrorCode.TIMEOUT, "no time left for this call")
        return left

    # ---- MySQL ----

    def _query(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        return self._queries((sql, params))[0]

    def _queries(self, *statements: tuple[str, tuple[Any, ...]]) -> list[list[dict[str, Any]]]:
        """Runs the statements on one snapshot of the data. There is no default schema, so the agent's own
        queries stay out of StreamHub's statement statistics."""
        left = self.left()
        connection = pymysql.connect(
            host=self._settings.mysql_host,
            port=self._settings.mysql_port,
            user=self._settings.mysql_user,
            password=self._settings.mysql_password.get_secret_value(),
            connect_timeout=left,
            read_timeout=left,
            init_command=f"SET SESSION time_zone = '+00:00', max_execution_time = {max(1, int(left * 1000))},"
            " transaction_read_only = ON",
            autocommit=True,
            cursorclass=DictCursor,
        )
        answers = []
        with connection, connection.cursor() as cursor:
            self.left()
            if len(statements) > 1:
                cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            for sql, params in statements:
                if len(statements) > 1:  # each may only use what the ones before it left
                    cursor.execute("SET SESSION max_execution_time = %s", (max(1, int(self.left() * 1000)),))
                self.left()  # nobody waits any longer: then do not even ask
                cursor.execute(sql, params or None)
                answers.append(list(cursor.fetchall()))
        return answers

    def _video_state(self, args: m.VideoArgs) -> m.VideoState:
        rows = self._query(
            f"SELECT author_id, status, published_at, deleted_at, next_dispatch_at IS NOT NULL AS pending"
            f" FROM {SCHEMA}.video_info WHERE id = %s",
            (args.video_id,),
        )
        if not rows:
            return m.VideoState(exists=False)
        row = rows[0]
        return m.VideoState(
            exists=True,
            author_id=str(row["author_id"]),
            status=row["status"],
            published_at=_utc(row["published_at"]),
            deleted_at=_utc(row["deleted_at"]),
            dispatch_pending=bool(row["pending"]),
        )

    def _follow_relation(self, args: m.RelationArgs) -> m.FollowRelation:
        rows, [unsent] = self._queries(
            (
                f"SELECT created_at FROM {SCHEMA}.user_follow WHERE follower_id = %s AND followee_id = %s",
                (args.viewer_id, args.author_id),
            ),
            (
                "CALL rootcause.count_unsent_follows(%s, %s)",
                (args.viewer_id, args.author_id),
            ),
        )
        return m.FollowRelation(
            following=bool(rows),
            since=_utc(rows[0]["created_at"]) if rows else None,
            events_unsent=unsent["events"],
        )

    def _fanout_mode(self, args: m.AuthorArgs) -> m.FanoutModeState:
        rows = self._query(
            f"SELECT fanout_mode, upgrade_requested, follower_count FROM {SCHEMA}.user_stat"
            " WHERE user_id = %s",
            (args.author_id,),
        )
        row = rows[0] if rows else None
        with self._redis() as redis:
            cached = redis.get(redis_keys.fanout_mode(args.author_id))
        return m.FanoutModeState(
            stored_mode=row["fanout_mode"] if row else None,
            cached_mode=cached,
            upgrade_requested=bool(row["upgrade_requested"]) if row else None,
            follower_count=row["follower_count"] if row else None,
        )

    def _like_consistency(self, args: m.LikeArgs) -> m.LikeConsistency:
        keys = redis_keys.like_sets(args.video_id)
        with self._redis() as redis:
            pipe = redis.pipeline()  # across nodes: the cluster client splits it
            for key in keys:
                pipe.scard(key)
            if args.viewer_id:
                pipe.sismember(redis_keys.like_set_for(args.video_id, args.viewer_id), args.viewer_id)
            sizes = pipe.execute()
        member = bool(sizes.pop()) if args.viewer_id else None
        loaded = {shard for shard, size in enumerate(sizes) if size}  # a loaded one holds a placeholder
        # After Redis: a like that is on its way is then rather seen as stored than as missing.
        shards, counters, own = self._queries(
            (
                f"SELECT shard, COUNT(*) AS users FROM {SCHEMA}.interaction_like_record"
                " WHERE video_id = %s AND status = 1 GROUP BY shard",
                (args.video_id,),
            ),
            (
                f"SELECT like_count, like_updated_at FROM {SCHEMA}.interaction_video_counter"
                " WHERE video_id = %s",
                (args.video_id,),
            ),
            (
                f"SELECT status, event_at FROM {SCHEMA}.interaction_like_record"
                " WHERE video_id = %s AND user_id = %s",
                (args.video_id, args.viewer_id),  # without a user no row matches
            ),
        )
        if args.viewer_id and redis_keys.like_shard(args.viewer_id) not in loaded:
            member = None
        return m.LikeConsistency(
            loaded_shards=len(loaded),
            cached=sum(sizes[shard] - 1 for shard in loaded),
            stored_in_loaded=sum(row["users"] for row in shards if row["shard"] in loaded),
            stored=sum(row["users"] for row in shards),
            counter=counters[0]["like_count"] if counters else None,
            counter_updated_at=_utc(counters[0]["like_updated_at"]) if counters else None,
            viewer_cached=member,
            viewer_stored=bool(own and own[0]["status"]) if args.viewer_id else None,
            viewer_stored_at=_utc(own[0]["event_at"]) if own else None,
        )

    def _compensation(self, args: m.CompensationArgs) -> m.CompensationStatus:
        table = f"{SCHEMA}.interaction_like_compensation"
        [row], own = self._queries(
            (
                "SELECT COUNT(*) AS pending, MIN(occurred_at) AS oldest, MIN(next_attempt_at) AS next"
                f" FROM {table} WHERE video_id = %s",
                (args.video_id,),
            ),
            (
                "CALL rootcause.latest_unsent_like(%s, %s)",
                (args.video_id, args.viewer_id),  # without a user no row matches
            ),
        )
        waits = bool(own and own[0]["delta"] > 0)
        return m.CompensationStatus(
            pending=row["pending"],
            oldest_at=_utc(row["oldest"]),
            next_attempt_at=_utc(row["next"]),
            viewer_waits=waits if args.viewer_id else None,
            viewer_since=_utc(own[0]["occurred_at"]) if waits else None,
        )

    def _top_digests(self, args: m.TopDigestsArgs) -> m.DigestList:
        if args.window:  # MySQL only has the totals of this moment
            raise ToolFailure(
                ErrorCode.SOURCE_UNAVAILABLE, "mysql keeps no earlier statement statistics", no_data=True
            )
        rows = self._query(
            "SELECT digest, digest_text, count_star, sum_timer_wait, max_timer_wait, sum_rows_examined,"
            " sum_rows_sent, first_seen FROM performance_schema.events_statements_summary_by_digest"
            " WHERE schema_name = %s AND digest_text LIKE 'SELECT%%' ORDER BY sum_timer_wait DESC LIMIT %s",
            (SCHEMA, args.limit),
        )
        return m.DigestList(
            digests=[
                m.DigestStat(
                    digest_id=row["DIGEST"],
                    statement=row["DIGEST_TEXT"],
                    executions=row["COUNT_STAR"],
                    total_ms=row["SUM_TIMER_WAIT"] / 1e9,  # picoseconds
                    max_ms=row["MAX_TIMER_WAIT"] / 1e9,
                    rows_examined=row["SUM_ROWS_EXAMINED"],
                    rows_sent=row["SUM_ROWS_SENT"],
                    first_seen=_utc(row["FIRST_SEEN"]),
                )
                for row in ({key.upper(): value for key, value in raw.items()} for raw in rows)
            ]
        )

    def _explain(self, args: m.ExplainArgs) -> m.ExplainPlan:
        # The sampled statement can hold literals of any query, so this account cannot read it. A stored
        # procedure of the lab explains it (EXPLAIN never runs it) and blanks the conditions.
        rows = self._query("CALL rootcause.explain_digest(%s)", (args.digest_id,))
        if not rows:
            raise ToolFailure(ErrorCode.UNKNOWN_TARGET, "no such statement digest")
        if rows[0]["plan"] is None:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "only a complete SELECT sample can be explained")
        accesses = list(read_accesses(json.loads(rows[0]["plan"])))
        if not accesses:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "the statement reads no table")
        return m.ExplainPlan(digest_id=args.digest_id, accesses=accesses)

    def _table_indexes(self, args: m.TableArgs) -> m.TableIndexes:
        rows = self._query(
            "SELECT index_name AS name, column_name AS col FROM information_schema.statistics"
            " WHERE table_schema = %s AND table_name = %s ORDER BY index_name, seq_in_index",
            (SCHEMA, args.table),
        )
        if not rows:  # every registered table has a primary key, so nothing visible means no access
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "this table is not visible to the read-only account")
        indexes: dict[str, list[str]] = {}
        for row in rows:
            indexes.setdefault(row["name"], []).append(row["col"])
        missing = [name for name in INVENTORY.tables[args.table] if name not in indexes]
        return m.TableIndexes(table=args.table, indexes=indexes, missing=missing)

    def _change_log(self, args: m.ChangeLogArgs) -> m.ChangeLog:
        rows = self._query(
            "SELECT changed_at, service, kind, summary FROM rootcause.change_log"
            " WHERE changed_at BETWEEN UTC_TIMESTAMP(3) - INTERVAL %s MINUTE AND UTC_TIMESTAMP(3)"
            " ORDER BY changed_at DESC, id DESC LIMIT %s",
            (args.minutes, _MAX_CHANGES),
        )
        return m.ChangeLog(
            changes=[
                m.Change(
                    at=_utc(row["changed_at"]),
                    service=row["service"],
                    kind=row["kind"],
                    summary=row["summary"],
                )
                for row in rows
            ]
        )

    # ---- Redis ----

    def _redis(self) -> RedisCluster:
        left = self.left()
        return RedisCluster(
            host=self._settings.redis_host,
            port=self._settings.redis_port,
            username=self._settings.redis_user,
            password=self._settings.redis_password.get_secret_value(),
            socket_timeout=left,
            socket_connect_timeout=left,
            retry=Retry(NoBackoff(), 0),
            decode_responses=True,
        )

    def _membership(self, key: str, video_id: str) -> m.TimelineMembership:
        with self._redis() as redis:
            pipe = redis.pipeline()  # one key, one node, one round trip
            pipe.zscore(key, video_id)
            pipe.zcard(key)
            pipe.zrange(key, 0, 0, withscores=True)
            score, size, oldest = pipe.execute()
        return m.TimelineMembership(
            present=score is not None,
            published_at=None if score is None else _from_millis(float(score)),
            size=size,
            oldest_at=_from_millis(float(oldest[0][1])) if oldest else None,
        )

    def _pull_follow(self, args: m.RelationArgs) -> m.PullFollowState:
        key = redis_keys.pull_follow(args.viewer_id)
        with self._redis() as redis:
            pipe = redis.pipeline()
            pipe.sismember(key, args.author_id)
            pipe.scard(key)
            present, size = pipe.execute()
        return m.PullFollowState(present=bool(present), size=size)

    # ---- Kafka: describe and list offsets only ----

    def _group(self, args: m.GroupArgs) -> m.GroupState:
        admin = AdminClient({"bootstrap.servers": self._settings.kafka_bootstrap, "log_level": 0})
        topic = INVENTORY.consumer_groups[args.group]
        # All topics, not this one: asking a broker for a named topic may create it.
        metadata = admin.list_topics(timeout=self.left()).topics.get(topic)
        if metadata is None:
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "the topic of this group does not exist")
        if metadata.error is not None:
            raise KafkaException(metadata.error)
        partitions = [TopicPartition(topic, number) for number in sorted(metadata.partitions)]
        options = {"request_timeout": self.left()}
        described = admin.describe_consumer_groups([args.group], **options)[args.group]
        committed = admin.list_consumer_group_offsets([GroupPartitions(args.group, partitions)], **options)
        found = {}
        if args.key and args.since:
            own = TopicPartition(topic, partition_of(args.key, len(partitions)))
            for name, at in (("first", args.since), ("later", args.since + m.EVENT_SPAN)):
                spec = OffsetSpec.for_timestamp(math.ceil(at.timestamp() * 1000))
                found[name] = admin.list_offsets({own: spec}, **options)[own]
        ends = admin.list_offsets({p: OffsetSpec.latest() for p in partitions}, **options)
        starts = admin.list_offsets({p: OffsetSpec.earliest() for p in partitions}, **options)
        group = described.result()
        offsets = committed_offsets(committed[args.group].result().topic_partitions, len(partitions))
        event = None
        if found:
            # Negative: no message is that young.
            at = {name: offset if (offset := f.result().offset) >= 0 else None for name, f in found.items()}
            end = ends[own].result().offset
            event = m.EventSpan(
                partition=own.partition, **{name: end if at[name] is None else at[name] for name in at}
            )
        return m.GroupState(
            event=event,
            state=group.state.name,
            members=len(group.members),
            partitions=[
                m.PartitionOffset(
                    partition=p.partition,
                    start=starts[p].result().offset,
                    end=ends[p].result().offset,
                    committed=offsets[p.partition],
                )
                for p in partitions
            ],
        )

    # ---- Prometheus ----

    def _range(self, args: m.RangeArgs) -> m.Series:
        if args.window.end > datetime.now(UTC) + _CLOCK_SKEW:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "the window ends in the future")
        params = {
            "query": promql(args.metric, args.target),
            "start": args.instants[0].timestamp(),
            "end": args.instants[-1].timestamp(),
            "step": args.step_seconds,
        }
        body = self._get(f"{self._settings.prometheus_url}/api/v1/query_range", params)
        return m.Series(metric=args.metric, target=args.target, samples=read_samples(body))

    def _get(self, url: str, params: dict[str, Any]) -> Any:
        body = bytearray()
        with self._http.stream("GET", url, params=params, timeout=self.left()) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():  # httpx limits the wait for each chunk, not the whole answer
                body += chunk
                self.left()
        return json.loads(body)

    # ---- Loki ----

    def _logs(self, args: m.LogArgs) -> m.LogLines:
        if args.window.end > datetime.now(UTC) + _CLOCK_SKEW:
            raise ToolFailure(ErrorCode.QUERY_REJECTED, "the window ends in the future")
        # A registered name, so it cannot close the quotes.
        stream = f'service="{args.service}"'
        start, end = args.window.start, args.window.end
        # A heartbeat of the collector says from when until when every line is stored. Without it, lost lines
        # would pass for a quiet service. Asked first: what is stored afterwards does no harm.
        until = datetime.now(UTC) + _CLOCK_SKEW
        after = start + timedelta(microseconds=1)
        beats = self._lines(f'{{{stream}, collector="heartbeat"}}', after, until, 1)
        if beats:
            [(at, text)] = beats[0]["values"]
            since, anchor = map(int, text.split())
            if since <= _nanos(start):
                reached = min(end, _from_nanos(at))
                found = self._lines(f'{{{stream}, level=~"WARN|ERROR"}}', start, reached, args.limit)
                # The anchor was there before all of these. Asked last: if it is there still, the store was
                # not emptied before the heartbeat came, nor since.
                first, tick = _from_nanos(anchor), timedelta(microseconds=1)
                if self._lines(f'{{{stream}, collector="anchor"}}', first, first + tick, 1):
                    return m.LogLines(service=args.service, lines=logs.read(found), collected_until=reached)
        message = "loki has no proof that the logs of this window were collected"
        raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message, no_data=True)

    def _lines(self, query: str, start: datetime, end: datetime, limit: int) -> list[dict[str, Any]]:
        if not self._settings.loki_url:
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "no log store is configured")
        params = {
            "query": query,
            "start": _nanos(start),
            "end": _nanos(end),
            "limit": limit,
            "direction": "backward",
        }
        return self._get(f"{self._settings.loki_url}/loki/api/v1/query_range", params)["data"]["result"]


def committed_offsets(partitions: list[TopicPartition], expected: int) -> dict[int, int | None]:
    """Kafka answers per partition: one can fail while the others are fine. A negative offset means that
    nothing was committed, which is not the same as offset 0."""
    for partition in partitions:
        if partition.error is not None:
            raise KafkaException(partition.error)
    if len(partitions) != expected:
        raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "kafka left out some partitions")
    return {p.partition: p.offset if p.offset >= 0 else None for p in partitions}


def read_accesses(plan: object) -> Iterator[m.TableAccess]:
    """Table accesses of an EXPLAIN FORMAT=JSON tree. Conditions are skipped: they can hold literals."""
    if isinstance(plan, list):
        for item in plan:
            yield from read_accesses(item)
    elif isinstance(plan, dict):
        if "table_name" in plan and "access_type" in plan:
            yield m.TableAccess(
                table=plan["table_name"],
                access_type=plan["access_type"],
                key=plan.get("key"),
                possible_keys=plan.get("possible_keys", []),
                rows_examined_per_scan=plan.get("rows_examined_per_scan"),
                filtered_percent=plan.get("filtered"),
            )
        for value in plan.values():
            yield from read_accesses(value)


def read_samples(body: dict[str, Any]) -> list[m.Sample]:
    """No series and NaN are gaps in the data. They are never read as 0."""
    result = body["data"]["result"]
    raw = result[0]["values"] if result else []
    samples = [
        m.Sample(at=datetime.fromtimestamp(at, UTC), value=float(value))
        for at, value in raw
        if value not in ("NaN", "+Inf", "-Inf")
    ]
    if not samples:
        raise ToolFailure(
            ErrorCode.SOURCE_UNAVAILABLE, "prometheus has no samples in this window", no_data=True
        )
    return samples


def _mysql_failure(error: pymysql.MySQLError) -> ToolFailure:
    code = error.args[0] if error.args else None
    if code == 3024 or (code in (2003, 2013) and "timed out" in str(error)):
        return ToolFailure(ErrorCode.TIMEOUT, "mysql timed out")
    if code in (1142, 1143, 1044):
        return ToolFailure(ErrorCode.QUERY_REJECTED, "mysql refused the query")
    if code == 1644:  # raised by our own procedure
        return ToolFailure(ErrorCode.QUERY_REJECTED, "the sample cannot be explained")
    if isinstance(error, pymysql.OperationalError | pymysql.InterfaceError):
        return ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "mysql is unavailable")
    return ToolFailure(ErrorCode.QUERY_REJECTED, f"mysql rejected the query (error {code})")


def _kafka_failure(error: KafkaException) -> ToolFailure:
    detail = error.args[0]
    if isinstance(detail, KafkaError) and detail.code() in (
        KafkaError._TIMED_OUT,
        KafkaError.REQUEST_TIMED_OUT,
    ):
        return ToolFailure(ErrorCode.TIMEOUT, "kafka timed out")
    return ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "kafka is unavailable")
