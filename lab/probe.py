"""What the experimenter reads, with write-capable accounts and without the agent's tools."""

import errno
import json
import time
from dataclasses import asdict, dataclass

import pymysql
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from lab import services
from lab.clock import now
from lab.config import KAFKA_BOOTSTRAP, MYSQL_PORT
from rootcause.resources import INVENTORY

GROUP, TOPIC = "streamhub-feed-fanout", "video.published"
LIKE_GROUP, LIKE_TOPIC = "streamhub-like-write-behind", "interaction.like"
FOLLOWER_PAGE = "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ? AND `follower_id` > ? %"


@dataclass(frozen=True)
class Reading:
    at: float
    produced: int
    consumed: int
    members: int

    @property
    def lag(self) -> int:
        return self.produced - self.consumed


@dataclass(frozen=True)
class QueryCost:
    """Cumulative cost of the fan-out's follower query."""

    calls: int
    ms: float
    rows: int


PORTS_FREE_WITHIN = 60


def root_connection() -> pymysql.Connection:
    """Without a default schema, like the agent: otherwise the experimenter's own statements would turn up
    among StreamHub's in the statement statistics, and give the experiment away.

    A surge can use up the ports of this machine: StreamHub opens new Redis connections for every fan-out, and
    a closed one keeps its port for 30 s. That passes, and a recovery must not fail because of it."""
    deadline = time.monotonic() + PORTS_FREE_WITHIN
    while True:
        try:
            return pymysql.connect(
                host="127.0.0.1",
                port=MYSQL_PORT,
                user="root",
                password="root",
                init_command="SET time_zone = '+00:00'",
                autocommit=True,
            )
        except pymysql.OperationalError as error:
            cause = getattr(error, "original_exception", None)
            if getattr(cause, "errno", None) != errno.EADDRNOTAVAIL or time.monotonic() > deadline:
                raise
        time.sleep(0.5)


class Unreadable(Exception):
    """The lab did not give a usable value. Never replaced by a guess."""


class Probe:
    def __init__(self, group: str = GROUP) -> None:
        self._group, self._topic = group, INVENTORY.consumer_groups[group]
        self._last: dict[tuple[str, int], int] = {}
        self._admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        partitions = self._admin.list_topics(self._topic, timeout=10).topics[self._topic].partitions
        self._partitions = [TopicPartition(self._topic, number) for number in partitions]

    def reading(self) -> Reading:
        """Consumed before produced, so that the lag is never negative."""
        request = [ConsumerGroupTopicPartitions(self._group, self._partitions)]
        committed = self._admin.list_consumer_group_offsets(request)[self._group].result(10).topic_partitions
        ends = self._admin.list_offsets({p: OffsetSpec.latest() for p in self._partitions})
        produced = self._forward("end", {p.partition: ends[p].result(10).offset for p in self._partitions})
        consumed = self._forward("committed", self._positions(committed))
        group = self._admin.describe_consumer_groups([self._group])[self._group].result(10)
        return Reading(now(), produced, consumed, len(group.members))

    def _forward(self, kind: str, offsets: dict[int, int]) -> int:
        """The sum. An offset that goes back would turn into a rate that nobody had."""
        for partition, offset in offsets.items():
            if offset < self._last.get((kind, partition), 0):
                raise Unreadable(f"the {kind} offset of partition {partition} went back")
            self._last[kind, partition] = offset
        return sum(offsets.values())

    def _positions(self, committed: list[TopicPartition]) -> dict[int, int]:
        if failed := [p for p in committed if p.error]:
            raise Unreadable(f"no offset for partition {failed[0].partition}: {failed[0].error}")
        if len(committed) != len(self._partitions):
            raise Unreadable(f"offsets of {len(committed)} partitions, expected {len(self._partitions)}")
        never = [TopicPartition(self._topic, p.partition) for p in committed if p.offset < 0]
        # The group starts reading at the oldest event, so that is where an uncommitted partition stands.
        oldest = self._admin.list_offsets({p: OffsetSpec.earliest() for p in never}) if never else {}
        positions = {p.partition: p.offset for p in committed if p.offset >= 0}
        return positions | {p.partition: future.result(10).offset for p, future in oldest.items()}


def missing_indexes(table: str = "user_follow") -> list[str]:
    with root_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT index_name FROM information_schema.statistics"
            " WHERE table_schema = 'streamhub' AND table_name = %s",
            (table,),
        )
        present = {row[0] for row in cursor.fetchall()}
    return sorted(set(INVENTORY.tables[table]) - present)


def waiting_likes() -> int:
    """Likes that Kafka did not take, in StreamHub's table for sending them again."""
    with root_connection() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM streamhub.interaction_like_compensation")
        return cursor.fetchone()[0]


def stored_likes(pairs: list[tuple[str, int]]) -> set[tuple[str, int]]:
    """Which of these (video, user) MySQL knows as active likes."""
    wanted = ", ".join(["(%s, %s)"] * len(pairs))
    with root_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT video_id, user_id FROM streamhub.interaction_like_record"
            f" WHERE status = 1 AND (video_id, user_id) IN ({wanted})",
            [value for pair in pairs for value in pair],
        )
        return {(str(video), user) for video, user in cursor.fetchall()}


def follower_page() -> QueryCost | None:
    """None: MySQL has no statistics on it, for example because it never ran."""
    with root_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT SUM(count_star), SUM(sum_timer_wait) / 1e9, SUM(sum_rows_examined)"
            " FROM performance_schema.events_statements_summary_by_digest"
            " WHERE schema_name = 'streamhub' AND digest_text LIKE %s",
            (FOLLOWER_PAGE,),
        )
        calls, ms, rows = cursor.fetchone()
    return None if calls is None else QueryCost(int(calls), float(ms), int(rows))


def follower_plan(author: int) -> dict[str, object]:
    with root_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "EXPLAIN FORMAT=JSON SELECT follower_id FROM streamhub.user_follow"
            " WHERE followee_id = %s AND follower_id > 0 ORDER BY follower_id LIMIT 501",
            (author,),
        )
        plan = json.loads(cursor.fetchone()[0])["query_block"]
    table = plan.get("ordering_operation", plan)["table"]
    return {name: table.get(name) for name in ("access_type", "key", "rows_examined_per_scan")}


def service_state() -> dict[str, bool]:
    return {name: services.healthy(name) for name in services.SERVICE_PORTS}


def as_record(reading: Reading) -> dict[str, float]:
    return asdict(reading) | {"lag": reading.lag}
