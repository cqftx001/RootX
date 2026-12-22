"""Loads streamhub.toml, the single list of StreamHub resources known to the agent."""

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files


class UnknownTargetError(ValueError):
    """A root cause type or target that is not registered."""


@dataclass(frozen=True)
class Inventory:
    commit: str
    services: frozenset[str]
    topics: frozenset[str]
    redis_prefixes: tuple[str, ...]
    consumer_groups: Mapping[str, str]
    tables: Mapping[str, Mapping[str, tuple[str, ...]]]
    # root cause type -> every accepted spelling -> canonical target
    root_cause_targets: Mapping[str, Mapping[str, str]]

    def canonical_target(self, root_cause: str, target: str) -> str:
        """Return the canonical name of ``target``, or raise if it may not be confirmed."""
        spellings = self.root_cause_targets.get(root_cause)
        if spellings is None:
            raise UnknownTargetError(f"root cause type {root_cause!r} is not enabled")
        if target not in spellings:
            raise UnknownTargetError(f"{target!r} is not a registered target of {root_cause!r}")
        return spellings[target]


def _spellings(targets: Mapping[str, list[str]]) -> dict[str, str]:
    result: dict[str, str] = {}
    for canonical, aliases in targets.items():
        for name in (canonical, *aliases):
            if result.setdefault(name, canonical) != canonical:
                raise ValueError(f"alias {name!r} points at two targets")
    return result


def load_inventory(text: str) -> Inventory:
    raw = tomllib.loads(text)
    return Inventory(
        commit=raw["commit"],
        services=frozenset(raw["services"]),
        topics=frozenset(raw["topics"]),
        redis_prefixes=tuple(raw["redis_prefixes"]),
        consumer_groups=dict(raw["consumer_groups"]),
        tables={
            table: {index: tuple(columns) for index, columns in indexes.items()}
            for table, indexes in raw["tables"].items()
        },
        root_cause_targets={kind: _spellings(entry["targets"]) for kind, entry in raw["root_causes"].items()},
    )


INVENTORY = load_inventory(files(__package__).joinpath("streamhub.toml").read_text(encoding="utf-8"))
