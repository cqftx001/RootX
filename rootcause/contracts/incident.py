"""What a user or an alert asks, and which objects the resulting incident may look at."""

from typing import Annotated, Literal, Self

from pydantic import AfterValidator, Field, model_validator

from rootcause.contracts.base import ContractModel, EntityId, Text, TimeWindow, UtcDatetime
from rootcause.resources import INVENTORY

Symptom = Literal[
    "feed_missing",
    "like_gap",
    "recommend_repeat",
    "detail_slow",
    "transcode_stuck",
    "component_alert",
    "regression",
]
Entry = Literal["complaint", "alert", "regression"]

# Fields without which a complaint cannot be traced to concrete objects (core paths only).
REQUIRED_SUBJECT: dict[str, tuple[str, ...]] = {
    "feed_missing": ("viewer_id", "author_id", "video_id"),
    "like_gap": ("video_id",),
}


def _known_service(value: str) -> str:
    if value not in INVENTORY.services:
        raise ValueError(f"unknown service {value!r}")
    return value


ServiceName = Annotated[str, AfterValidator(_known_service)]


class Subject(ContractModel):
    viewer_id: EntityId | None = None
    author_id: EntityId | None = None
    video_id: EntityId | None = None
    request_id: Text | None = None


class ObservationContext(ContractModel):
    refresh: bool | None = None
    cursor: str | None = None
    page_size: int | None = Field(default=None, ge=1, le=50)  # StreamHub accepts 1..50
    baseline_ref: str | None = None
    candidate_ref: str | None = None


class Alert(ContractModel):
    name: Text
    labels: dict[str, str]
    starts_at: UtcDatetime
    value: float | None = None


class IncidentRequest(ContractModel):
    """Body of ``POST /incidents``. The ids in it are claims, not permissions."""

    entry: Entry
    symptom: Symptom
    observed_at: UtcDatetime
    subject: Subject = Subject()
    context: ObservationContext = ObservationContext()
    question: Text | None = None

    def missing_fields(self) -> list[str]:
        """Subject fields the caller still has to supply before a single object can be traced."""
        if self.entry != "complaint":
            return []
        required = REQUIRED_SUBJECT.get(self.symptom, ())
        return [f"subject.{name}" for name in required if getattr(self.subject, name) is None]


class Scope(ContractModel):
    """Server-side grant: the test objects one incident may read. Never built from user input."""

    scope_ref: Text
    environment: Literal["lab"]
    viewer_ids: frozenset[EntityId] = frozenset()
    author_ids: frozenset[EntityId] = frozenset()
    video_ids: frozenset[EntityId] = frozenset()
    request_ids: frozenset[Text] = frozenset()

    def denied_fields(self, subject: Subject) -> list[str]:
        """Subject fields that name an object outside the grant."""
        granted = {
            "viewer_id": self.viewer_ids,
            "author_id": self.author_ids,
            "video_id": self.video_ids,
            "request_id": self.request_ids,
        }
        return [
            f"subject.{name}"
            for name, allowed in granted.items()
            if (value := getattr(subject, name)) is not None and value not in allowed
        ]


class Incident(ContractModel):
    incident_id: Text
    entry: Entry
    symptom: Symptom
    observed_at: UtcDatetime
    subject: Subject
    context: ObservationContext
    question: Text | None = None
    alerts: list[Alert] = []
    window: TimeWindow
    baseline: TimeWindow
    services: list[ServiceName]
    scope_ref: Text
    snapshot_id: Text | None = None

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.baseline.end > self.window.start:
            raise ValueError("the baseline must end before the incident window starts")
        if self.entry == "alert" and not self.alerts:
            raise ValueError("an alert incident needs at least one alert")
        return self
