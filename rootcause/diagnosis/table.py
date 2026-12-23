"""Loads rules.toml. What its names mean is checked where they are used: in ``rules`` and ``verify``."""

import hashlib
import tomllib
from importlib.resources import files

from pydantic import Field

from rootcause.contracts.base import ContractModel, Text
from rootcause.contracts.diagnosis import RootCauseType


class Limits(ContractModel):
    delivery_seconds: float = Field(gt=0)
    storing_seconds: float = Field(gt=0)
    covered: float = Field(gt=0, le=1)
    risen: float = Field(gt=1)
    surged: float = Field(gt=1)
    slowed: float = Field(gt=0, lt=1)
    degraded: float = Field(gt=1)
    similar: float = Field(gt=1)


class Step(ContractModel):
    ask: list[Text] = []
    when: list[Text] = Field(min_length=1)
    then: list[Text]
    cause: RootCauseType


class Cause(ContractModel):
    type: RootCauseType
    target: Text
    title: Text
    needs: list[Text] = Field(min_length=1)
    distinguishes: list[Text] = []
    refuted_by: list[Text] = Field(min_length=1)


class Path(ContractModel):
    steps: list[Step] = []
    causes: list[Cause]


class RuleTable(ContractModel):
    limits: Limits
    feed_missing: Path
    like_gap: Path


_TEXT = files(__package__).joinpath("rules.toml").read_bytes()
RULES = RuleTable.model_validate(tomllib.loads(_TEXT.decode()))
RULES_HASH = hashlib.sha256(_TEXT).hexdigest()
