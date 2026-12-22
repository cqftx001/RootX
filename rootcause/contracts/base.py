"""Shared building blocks of every contract."""

from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

MAX_WINDOW = timedelta(hours=2)
_MAX_ID = 2**63 - 1


class ContractModel(BaseModel):
    """Unknown fields are errors, and fields cannot be reassigned after validation.

    ``frozen`` does not stop someone from mutating a list inside a model, or from skipping validation with
    ``model_copy``. Instances are therefore validated again whenever they enter another contract.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False, revalidate_instances="always")


def _to_utc(value: datetime) -> datetime:
    try:
        return value.astimezone(UTC)
    except OverflowError as error:
        raise ValueError("time is out of range in UTC") from error


def _fits_bigint(value: str) -> str:
    if int(value) > _MAX_ID:
        raise ValueError("id does not fit in a signed 64-bit integer")
    return value


UtcDatetime = Annotated[AwareDatetime, AfterValidator(_to_utc)]
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
# Snowflake ids travel as strings: JSON numbers lose precision above 2^53. 0 is a placeholder in StreamHub.
EntityId = Annotated[str, StringConstraints(pattern=r"^[1-9][0-9]{0,18}$"), AfterValidator(_fits_bigint)]


class TimeWindow(ContractModel):
    start: UtcDatetime
    end: UtcDatetime

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.end <= self.start:
            raise ValueError("window end must be after its start")
        if self.end - self.start > MAX_WINDOW:
            raise ValueError("window must not exceed 2 hours")
        return self


class ErrorCode(StrEnum):
    TIMEOUT = "E_TIMEOUT"
    SOURCE_UNAVAILABLE = "E_SOURCE_UNAVAILABLE"
    QUERY_REJECTED = "E_QUERY_REJECTED"
    NOT_IN_SNAPSHOT = "E_NOT_IN_SNAPSHOT"
    STALE_DATA = "E_STALE_DATA"
    SCOPE_DENIED = "E_SCOPE_DENIED"
    BUDGET_EXCEEDED = "E_BUDGET_EXCEEDED"
    UNKNOWN_TARGET = "E_UNKNOWN_TARGET"
    LLM_INVALID_OUTPUT = "E_LLM_INVALID_OUTPUT"


RETRYABLE = frozenset({ErrorCode.TIMEOUT, ErrorCode.LLM_INVALID_OUTPUT})


class ToolError(ContractModel):
    code: ErrorCode
    message: Text
    retryable: bool

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.retryable != (self.code in RETRYABLE):
            raise ValueError(f"retryable must be {self.code in RETRYABLE} for {self.code}")
        return self

    @classmethod
    def of(cls, code: ErrorCode, message: str) -> Self:
        return cls(code=code, message=message, retryable=code in RETRYABLE)


_NULL = {"type": "null"}
# The same rule as ToolResult._check, for readers that only have the JSON Schema.
_DATA_OR_ERROR = {
    "oneOf": [
        {
            "properties": {"ok": {"const": True}, "data": {"not": _NULL}, "error": _NULL},
            "required": ["data"],
        },
        {
            "properties": {"ok": {"const": False}, "data": _NULL, "error": {"not": _NULL}},
            "required": ["error"],
        },
    ]
}


class ToolResult[T](ContractModel):
    model_config = ConfigDict(json_schema_extra=_DATA_OR_ERROR)

    contract_version: Literal["1"] = "1"
    ok: bool
    data: T | None = None
    error: ToolError | None = None
    source: Literal["live", "replay"]
    cost_class: Literal["cheap", "normal", "heavy"]
    elapsed_ms: int = Field(ge=0)
    evidence_ids: list[Text] = []  # a failed call may still yield source_unavailable evidence

    @model_validator(mode="after")
    def _check(self) -> Self:
        if self.ok and (self.data is None or self.error is not None):
            raise ValueError("a successful result carries data and no error")
        if not self.ok and (self.data is not None or self.error is None):
            raise ValueError("a failed result carries an error and no data")
        return self


class Budget(ContractModel):
    """What is left to spend on one incident."""

    calls: int = Field(ge=0)
    heavy_calls: int = Field(ge=0)
    tokens: int = Field(ge=0)
    wall_ms: int = Field(ge=0)
