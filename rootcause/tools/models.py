"""Arguments and results of the atomic tools for the following feed (B1)."""

from typing import Annotated, Literal, Self

from pydantic import AfterValidator, Field, StringConstraints, model_validator
from pydantic_core import PydanticCustomError

from rootcause.contracts.base import ContractModel, EntityId, TimeWindow, UtcDatetime
from rootcause.resources import INVENTORY

UNKNOWN_TARGET = "unknown_target"


def _registered(names: object, label: str) -> AfterValidator:
    def check(value: str) -> str:
        if value not in names:  # type: ignore[operator]
            raise PydanticCustomError(UNKNOWN_TARGET, "{label} is not in the resource list", {"label": label})
        return value

    return AfterValidator(check)


GroupName = Annotated[str, _registered(INVENTORY.consumer_groups, "consumer group")]
TableName = Annotated[str, _registered(INVENTORY.tables, "table")]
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


class GroupArgs(ContractModel):
    group: GroupName


class TopDigestsArgs(ContractModel):
    limit: int = Field(default=10, ge=1, le=20)


class ExplainArgs(ContractModel):
    digest_id: DigestId


class TableArgs(ContractModel):
    table: TableName


Metric = Literal["produce_rate", "consume_rate", "group_lag", "group_members", "service_up"]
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
    step_seconds: int = Field(default=15, ge=5, le=300)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.target not in METRIC_TARGETS[self.metric]:  # type: ignore[operator]
            raise PydanticCustomError(UNKNOWN_TARGET, "metric target is not in the resource list")
        return self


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


class FanoutModeState(ContractModel):
    """Both copies are kept: the worker acts on the cached one, and they may disagree during an upgrade."""

    stored_mode: Literal["PUSH", "PULL"] | None
    cached_mode: Literal["PUSH", "PULL"] | None
    upgrade_requested: bool
    follower_count: int | None


class TimelineMembership(ContractModel):
    present: bool
    published_at: UtcDatetime | None = None
    size: int
    # Timelines keep only the newest entries. A video older than this may have been trimmed.
    oldest_at: UtcDatetime | None = None


class PullFollowState(ContractModel):
    present: bool
    size: int


class PartitionOffset(ContractModel):
    partition: int
    end: int
    committed: int | None  # None: this group never committed here

    @property
    def lag(self) -> int | None:
        if self.committed is None:
            return 0 if self.end == 0 else None
        return max(0, self.end - self.committed)


class GroupState(ContractModel):
    state: str
    members: int
    partitions: list[PartitionOffset]

    @property
    def lag(self) -> int | None:
        """Total lag, or None when some partition's lag is unknown."""
        lags = [partition.lag for partition in self.partitions]
        return None if None in lags else sum(lag for lag in lags if lag is not None)


class DigestStat(ContractModel):
    """Counters since the server started. A window needs the difference of two readings."""

    digest_id: DigestId
    statement: str  # normalized by MySQL: literals are already "?"
    executions: int
    total_ms: float
    max_ms: float
    rows_examined: int
    rows_sent: int


class DigestList(ContractModel):
    digests: list[DigestStat]


class TableAccess(ContractModel):
    """The parts of a plan that carry no literal values."""

    table: str
    access_type: str
    key: str | None
    possible_keys: list[str]
    rows_examined_per_scan: int | None
    filtered_percent: float | None


class ExplainPlan(ContractModel):
    digest_id: DigestId
    accesses: list[TableAccess]


class TableIndexes(ContractModel):
    table: TableName
    indexes: dict[str, list[str]]
    missing: list[str]  # registered for this table but not present


class Sample(ContractModel):
    at: UtcDatetime
    value: float


class Series(ContractModel):
    metric: Metric
    target: str
    samples: list[Sample]
