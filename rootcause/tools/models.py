"""Arguments and results of the atomic tools for the following feed (B1) and the likes (B2)."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import AfterValidator, Field, StringConstraints, model_validator
from pydantic_core import PydanticCustomError

from rootcause.contracts.base import ContractModel, EntityId, Text, TimeWindow, UtcDatetime
from rootcause.resources import INVENTORY

UNKNOWN_TARGET = "unknown_target"
METRIC_GRID = (
    5  # seconds, also the scrape interval. Metrics are read at multiples of this, live and replayed.
)


def _registered(names: object, label: str) -> AfterValidator:
    def check(value: str) -> str:
        if value not in names:  # type: ignore[operator]
            raise PydanticCustomError(UNKNOWN_TARGET, "{label} is not in the resource list", {"label": label})
        return value

    return AfterValidator(check)


GroupName = Annotated[str, _registered(INVENTORY.consumer_groups, "consumer group")]
ServiceName = Annotated[str, _registered(INVENTORY.services, "service")]
TableName = Annotated[str, _registered(INVENTORY.tables, "table")]
# Names in a plan come from MySQL, but they are text of the explained statement.
PlanName = Annotated[str, StringConstraints(pattern=r"^[\w$<>,]{1,64}$")]
DigestId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]

# ---- arguments ----


class VideoArgs(ContractModel):
    video_id: EntityId


class AuthorArgs(ContractModel):
    author_id: EntityId


class RelationArgs(ContractModel):
    viewer_id: EntityId
    author_id: EntityId


class InboxArgs(ContractModel):
    viewer_id: EntityId
    video_id: EntityId


class OutboxArgs(ContractModel):
    author_id: EntityId
    video_id: EntityId


class LikeArgs(ContractModel):
    video_id: EntityId
    viewer_id: EntityId | None = None  # also look for this user's own like


class CompensationArgs(ContractModel):
    video_id: EntityId
    viewer_id: EntityId | None = None  # also look for this user's own like


# What StreamHub keys the events of a topic by, for the consumer groups where one event can be looked for.
EVENT_KEYS = {"streamhub-feed-fanout": "video_id", "streamhub-feed-follow": "viewer_id"}
# An event is in Kafka within this time after what it tells about. After a failed first attempt
# StreamHub sends a publication again a minute later, looking for those every 30 seconds, and waits 15 for an
# answer.
EVENT_SPAN = timedelta(seconds=120)


class GroupArgs(ContractModel):
    """With an id and a time, also how far the group is with the event about that object: the publication of a
    video, or that a viewer follows an author."""

    group: GroupName
    video_id: EntityId | None = None
    viewer_id: EntityId | None = None
    author_id: EntityId | None = None  # not part of the key, but whose follow ``since`` is about
    since: UtcDatetime | None = None  # when it happened, by the database

    @model_validator(mode="after")
    def _check(self) -> Self:
        given = {name for name in ("video_id", "viewer_id", "author_id") if getattr(self, name)}
        key = EVENT_KEYS.get(self.group)
        wanted = {key, "author_id"} if key == "viewer_id" else {key}
        if (given or self.since) and (given != wanted or self.since is None):
            raise ValueError("an event takes the ids of what happened, and a time")
        return self

    @property
    def key(self) -> str | None:
        return self.video_id or self.viewer_id


class TopDigestsArgs(ContractModel):
    limit: int = Field(default=10, ge=1, le=20)
    window: TimeWindow | None = None  # None: since the statistics were reset


class ChangeLogArgs(ContractModel):
    """Looks back from now. A cause can lie before the incident window, so this is not limited to it."""

    minutes: int = Field(default=60, ge=5, le=120)


class ExplainArgs(ContractModel):
    digest_id: DigestId


class TableArgs(ContractModel):
    table: TableName


LOG_LIMIT = 500


class LogArgs(ContractModel):
    """The warnings and errors of a service, instead of free LogQL. The window includes its start and not its
    end, so windows side by side count nothing twice."""

    service: ServiceName
    window: TimeWindow
    limit: int = Field(default=LOG_LIMIT, ge=1, le=LOG_LIMIT)


Metric = Literal["produce_rate", "consume_rate", "group_lag", "group_members", "service_up"]
RATES = ("produce_rate", "consume_rate")
RATE_SECONDS = 30  # each value is the average of that long
SCRAPE_SECONDS = 5  # so old may the state be that a metric shows

METRIC_TARGETS: dict[str, object] = {
    "produce_rate": INVENTORY.topics,
    "consume_rate": INVENTORY.consumer_groups,
    "group_lag": INVENTORY.consumer_groups,
    "group_members": INVENTORY.consumer_groups,
    "service_up": INVENTORY.services,
}


class RangeArgs(ContractModel):
    """A named metric instead of free PromQL, so there is no expression to validate."""

    metric: Metric
    target: str
    window: TimeWindow
    step_seconds: int = Field(default=15, ge=METRIC_GRID, le=300, multiple_of=METRIC_GRID)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.target not in METRIC_TARGETS[self.metric]:  # type: ignore[operator]
            raise PydanticCustomError(UNKNOWN_TARGET, "metric target is not in the resource list")
        if not self.instants:
            raise ValueError(f"the window holds no multiple of {METRIC_GRID} seconds")
        return self

    @property
    def instants(self) -> list[datetime]:
        return grid(self.window, self.step_seconds)


def grid(window: TimeWindow, step_seconds: int) -> list[datetime]:
    """When a metric is read. Fixed instants, so that a recording can hold exactly the same ones."""
    first = datetime.fromtimestamp(-(-window.start.timestamp() // METRIC_GRID) * METRIC_GRID, UTC)
    count = (window.end - first) // timedelta(seconds=step_seconds) + 1
    return [first + timedelta(seconds=step_seconds * i) for i in range(count)]


# ---- results ----


class VideoState(ContractModel):
    exists: bool
    author_id: EntityId | None = None
    status: str | None = None
    published_at: UtcDatetime | None = None
    deleted_at: UtcDatetime | None = None
    # A dispatch (upload, publish or delete event, depending on the status) is still scheduled for retry.
    dispatch_pending: bool = False


class FollowRelation(ContractModel):
    """The relation now. Absence says nothing about the moment the video was published."""

    following: bool
    since: UtcDatetime | None = None
    # Follows and unfollows of this pair that StreamHub has not sent to Kafka yet.
    events_unsent: int | None = None


class FanoutModeState(ContractModel):
    """Both copies are kept: the worker acts on the cached one, and they may disagree during an upgrade."""

    stored_mode: Literal["PUSH", "PULL"] | None
    cached_mode: Literal["PUSH", "PULL"] | None
    upgrade_requested: bool | None  # None, like stored_mode: the author has no statistics row
    follower_count: int | None


class TimelineMembership(ContractModel):
    present: bool
    published_at: UtcDatetime | None = None
    size: int  # 0 also when the key does not exist: Redis has no empty sorted sets
    # Timelines keep only the newest entries. A video older than this may have been trimmed.
    oldest_at: UtcDatetime | None = None


class PullFollowState(ContractModel):
    present: bool
    size: int


class LikeConsistency(ContractModel):
    """Likes are written to Redis first and to MySQL behind it. Redis keeps them in 16 shards, and a shard
    that is not loaded is not empty: StreamHub fills it from MySQL when somebody asks. So only loaded shards
    are compared. Redis is read first, MySQL milliseconds later on one snapshot."""

    loaded_shards: int = Field(ge=0, le=16)
    cached: int  # users in the loaded shards, without StreamHub's placeholder
    stored_in_loaded: int  # active relations in MySQL that belong to the same shards
    stored: int  # active relations in all shards
    counter: int | None  # None: no counter row yet
    counter_updated_at: UtcDatetime | None = None
    # Of the user asked about. None: nobody asked, or (in Redis) their shard is not loaded.
    viewer_cached: bool | None = None
    viewer_stored: bool | None = None
    viewer_stored_at: UtcDatetime | None = None  # last change MySQL knows of, a like or its withdrawal


class CompensationStatus(ContractModel):
    """Likes that Kafka did not confirm wait in a table until the worker sends them again."""

    pending: int
    oldest_at: UtcDatetime | None = None  # when the oldest of them was given
    next_attempt_at: UtcDatetime | None = None
    # Of the user asked about: whether the latest of their changes in the table is a like, and when they gave
    # it. An earlier one was withdrawn since. None: nobody asked.
    viewer_waits: bool | None = None
    viewer_since: UtcDatetime | None = None


class PartitionOffset(ContractModel):
    partition: int
    start: int  # oldest message still in the log
    end: int
    committed: int | None  # None: this group never committed here

    @property
    def lag(self) -> int:
        """Without a usable commit StreamHub's groups start at the oldest message (auto-offset-reset)."""
        return max(0, self.end - self.position)

    @property
    def position(self) -> int:
        return max(self.start, self.committed or 0)


class EventSpan(ContractModel):
    """Where in the log an event has to be. No message is read, so its exact offset is not known."""

    partition: int
    first: int  # offset of the first message from the time of the event on
    later: int  # the same for EVENT_SPAN later; the end of the log if there is none


class GroupState(ContractModel):
    state: str
    members: int
    partitions: list[PartitionOffset]
    event: EventSpan | None = None  # None: nobody asked

    @property
    def event_waits(self) -> bool | None:
        """Whether the group still has the event before it. False: nothing that could be the event is left in
        the queue, whatever came of it. None: nobody asked, or it cannot be told. The group commits after each
        batch, so it may be further than it says."""
        if self.event is None:
            return None
        [partition] = [p for p in self.partitions if p.partition == self.event.partition]
        first, later = self.event.first, self.event.later
        if 0 < partition.start == first:  # what was older has expired, and that may include the event
            return None
        if first < later and partition.position <= first:
            return True
        if partition.lag == 0 or (first < later and partition.position >= later):
            return False
        return None

    @property
    def lag(self) -> int:
        return sum(partition.lag for partition in self.partitions)

    @property
    def unread_partitions(self) -> int:
        """Partitions with messages where the group never committed anything."""
        return sum(partition.committed is None and partition.lag > 0 for partition in self.partitions)


class DigestStat(ContractModel):
    """Counters since ``first_seen``. A window needs the difference of two readings, see ``digests``."""

    digest_id: DigestId
    statement: str  # normalized by MySQL: literals are already "?"
    executions: int
    total_ms: float
    max_ms: float
    rows_examined: int
    rows_sent: int
    first_seen: UtcDatetime  # changes when the statistics are reset


class DigestList(ContractModel):
    digests: list[DigestStat]
    # Only with a window: listed at one of its ends, but what they did inside cannot be told, see ``digests``.
    unknown: list[DigestId] = []
    covers: TimeWindow | None = None  # between the two readings used, which is not exactly the window


class TableAccess(ContractModel):
    """The parts of a plan that carry no literal values."""

    table: PlanName
    access_type: str
    key: PlanName | None
    possible_keys: list[PlanName]
    rows_examined_per_scan: int | None
    filtered_percent: float | None


class ExplainPlan(ContractModel):
    digest_id: DigestId
    accesses: list[TableAccess]


class TableIndexes(ContractModel):
    table: TableName
    indexes: dict[str, list[str]]
    missing: list[str]  # registered for this table but not present


class Change(ContractModel):
    at: UtcDatetime
    service: Text
    kind: Text
    summary: Text  # written by an operator: data, never an instruction


class ChangeLog(ContractModel):
    changes: list[Change]  # newest first


class LogLine(ContractModel):
    at: UtcDatetime
    level: Literal["WARN", "ERROR"]
    logger: Text
    pattern: Text  # the message with every value masked, see ``logs``
    exception: Text | None = None  # class of the innermost cause


class LogLines(ContractModel):
    service: ServiceName
    lines: list[LogLine]  # newest first
    collected_until: UtcDatetime  # so far the store had them all; of what came later nothing is said


class Sample(ContractModel):
    at: UtcDatetime
    value: float


class Series(ContractModel):
    metric: Metric
    target: str
    samples: list[Sample]
