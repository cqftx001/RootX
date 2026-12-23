"""What a recorded incident looks like on disk. The recorder writes it once; replay only reads it."""

from typing import Literal, Self

from pydantic import Field, JsonValue, model_validator

from rootcause.contracts.base import ContractModel, ErrorCode, Text, UtcDatetime
from rootcause.contracts.incident import Incident, Scope


class SnapshotReading(ContractModel):
    """One answer of one tool while the incident was running. A failed call is a reading, too."""

    tool: Text
    args: dict[str, JsonValue]
    observed_at: UtcDatetime
    available_at: UtcDatetime
    complete: bool = True
    data: dict[str, JsonValue] | None = None
    error: ErrorCode | None = None
    message: Text | None = None
    no_data: bool = False  # the source answered, but had nothing

    @model_validator(mode="after")
    def _check(self) -> Self:
        if (self.data is None) == (self.error is None):
            raise ValueError("a reading holds either data or an error")
        if (self.error is None) != (self.message is None) or (self.no_data and self.error is None):
            raise ValueError("message and no_data describe an error")
        if self.available_at < self.observed_at:
            raise ValueError("a reading cannot be available before it was observed")
        return self


class SamplingCost(ContractModel):
    """What the recording itself asked of the sources."""

    period_seconds: float = Field(gt=0)
    readings: int = Field(ge=0)
    failed: int = Field(ge=0)  # without those the source answered with "nothing there"
    total_ms: int = Field(ge=0)
    max_ms: int = Field(ge=0)


class SnapshotIncident(ContractModel):
    incident: Incident
    scope: Scope


class SnapshotManifest(ContractModel):
    format_version: Literal["1"] = "1"
    snapshot_id: Text  # derived from the readings, the incident and the cutoff, so it changes with them
    as_of: UtcDatetime  # the diagnosis cutoff: nothing later is in here
    streamhub_commit: Text
    readings_sha256: Text
    sampling: dict[str, SamplingCost]
