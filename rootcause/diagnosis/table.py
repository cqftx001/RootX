"""Loads rules.toml. What its names mean is checked where they are used: in ``rules`` and ``verify``."""

import hashlib
import tomllib
from importlib.resources import files
from typing import Self

from pydantic import Field, model_validator

from rootcause.contracts.base import ContractModel, Text
from rootcause.contracts.diagnosis import RootCauseType


class Limits(ContractModel):
    delivery_seconds: float = Field(gt=0)
    settling_seconds: float = Field(gt=0)
    storing_seconds: float = Field(gt=0)
    outage_seconds: float = Field(gt=0)
    covered: float = Field(gt=0, le=1)
    risen: float = Field(gt=1)
    surged: float = Field(gt=1)
    slowed: float = Field(gt=0, lt=1)
    degraded: float = Field(gt=1)
    slower: float = Field(gt=1)
    multiplied: float = Field(gt=1)
    similar: float = Field(gt=1)


class Step(ContractModel):
    ask: list[Text] = []
    when: list[Text] = Field(min_length=1)
    then: list[Text] = []
    cause: RootCauseType


class Cause(ContractModel):
    type: RootCauseType
    target: Text
    title: Text
    needs: list[Text] = Field(min_length=1)
    distinguishes: list[Text] = []
    refuted_by: list[Text] = Field(min_length=1)


class Path(ContractModel):
    causes: list[Cause] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if len({cause.type for cause in self.causes}) < len(self.causes):
            raise ValueError("a cause is there twice")
        return self


class SteppedPath(Path):
    steps: list[Step] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_steps(self) -> Self:
        if unknown := {step.cause for step in self.steps} - {cause.type for cause in self.causes}:
            raise ValueError(f"no such cause: {', '.join(sorted(unknown))}")
        return self


class RuleTable(ContractModel):
    limits: Limits
    feed_missing: SteppedPath
    like_gap: Path


_TEXT = files(__package__).joinpath("rules.toml").read_bytes()
RULES = RuleTable.model_validate(tomllib.loads(_TEXT.decode()))
RULES_HASH = hashlib.sha256(_TEXT).hexdigest()
