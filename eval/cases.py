"""Which recordings make up the prototype set. Fixed before they were made, so that none can be picked by how
well an agent does on it. Names like F01 give the answer away and never reach the agent."""

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class Case:
    name: str  # kind and number
    scenario: str
    params: dict[str, Any] = field(default_factory=dict)  # of the experiment, besides record=true
    hidden: tuple[str, ...] = ()  # sources the replay withholds
    top_confidence: str = "high"  # the most that is justified with what is hidden
    rule_out: tuple[tuple[str, str], ...] = ()  # tempting explanations the report has to reject explicitly

    @property
    def escalates(self) -> bool:
        """The rules alone are not expected to solve it (plan 4.3)."""
        return self.kind.startswith("S")

    @property
    def kind(self) -> str:
        return self.name.partition("-")[0]


# There are no logs in the lab, so the missing source of S8a is the metrics (docs/execution/T0.7.md).
_NO_METRICS: dict[str, Any] = {"hidden": ("prometheus",), "top_confidence": "medium"}
_PEAK: dict[str, Any] = {"rule_out": (("traffic.surge", "video.published"),)}

CASES = (
    Case("F01-1", "missing_index", {"seed": 1, "log_change": True, "unrelated_changes": 2}),
    Case("F01-2", "missing_index", {"seed": 11, "publish_rate": 6}),
    Case("F01-3", "missing_index", {"seed": 12, "unrelated_changes": 0}),
    Case("F08-1", "worker_down", {"seed": 3}),
    Case("F08-2", "worker_down", {"seed": 41, "publish_rate": 6}),
    Case("F08-3", "worker_down", {"seed": 42, "unrelated_changes": 3}),
    Case("F09-1", "publish_surge", {"seed": 4}),
    Case("F09-2", "publish_surge", {"seed": 51, "surge_rate": 45}),
    Case("F09-3", "publish_surge", {"seed": 52, "unrelated_changes": 2}),
    Case("N01-1", "pull_author", {"seed": 6}),
    Case("N01-2", "pull_author", {"seed": 61, "unrelated_changes": 3}),
    Case("N01-3", "pull_author", {"seed": 62, "publish_rate": 6}),
    Case("S1-1", "missing_index", {"seed": 2, "peak_rate": 15}, **_PEAK),
    Case("S1-2", "missing_index", {"seed": 31, "peak_rate": 12}, **_PEAK),
    Case("S1-3", "missing_index", {"seed": 32, "peak_rate": 18, "log_change": True}, **_PEAK),
    Case("S8a-1", "missing_index", {"seed": 21}, **_NO_METRICS),
    Case("S8a-2", "missing_index", {"seed": 22, "publish_rate": 6}, **_NO_METRICS),
    Case("S8a-3", "missing_index", {"seed": 23, "log_change": True, "unrelated_changes": 3}, **_NO_METRICS),
)
