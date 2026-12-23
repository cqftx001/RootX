"""What one run has asked so far. The checks write it, facts and verification only read it."""

from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel

from rootcause.contracts.base import ErrorCode, TimeWindow
from rootcause.contracts.incident import Incident
from rootcause.tools import models as m
from rootcause.tools.registry import TOOLS
from rootcause.tools.toolbox import Toolbox

SOURCE_DOWN = (ErrorCode.SOURCE_UNAVAILABLE, ErrorCode.TIMEOUT)


@dataclass(frozen=True)
class Reading:
    tool: str
    args: Any
    data: Any  # None: no answer
    evidence_ids: tuple[str, ...]  # of a failure, too, if it shows that the source is missing
    error: ErrorCode | None = None


class Casebook:
    def __init__(self, incident: Incident, tools: Toolbox) -> None:
        self.incident = incident
        self.tools = tools
        self.readings: list[Reading] = []
        self.down: dict[str, Reading] = {}  # by source; the first failure stands for all later ones

    def ask(self, tool: str, **args: object) -> Reading:
        """Never asks the same twice, and leaves a source alone once it has failed."""
        parsed = _parse(tool, args)
        if parsed is None:
            return Reading(tool, args, None, ())
        if known := self._find(tool, parsed):
            return known
        source = TOOLS[tool].source
        if source in self.down:
            return self.down[source]
        result = self.tools.call(tool, parsed.model_dump(mode="json"))
        code = result.error.code if result.error else None
        reading = Reading(tool, parsed, result.data, tuple(result.evidence_ids), code)
        self.readings.append(reading)
        if code in SOURCE_DOWN and not self._answered(reading):
            self.down[source] = reading
        return reading

    def renew(self, tool: str, **args: object) -> Reading:
        """Asks once more, because something else had to be known before the answer means anything."""
        parsed = _parse(tool, args)
        old = self._find(tool, parsed) if parsed else None
        if old:
            self.readings.remove(old)
        return self.ask(tool, **args)

    def look(self, tool: str, **args: object) -> Reading | None:
        """An answer that is already there. Costs nothing."""
        parsed = _parse(tool, args)
        found = self._find(tool, parsed) if parsed else None
        return found if found and found.data is not None else None

    def _answered(self, failure: Reading) -> bool:
        """The source works and just has nothing to say about this one question."""
        gaps = (self.tools.evidence[i] for i in failure.evidence_ids)
        return any(gap.values.get("source_answered") == "yes" for gap in gaps)

    def gaps(self) -> list[Reading]:
        """Questions that stayed open, in full or in part: the data was missing, too old or out of reach."""
        return [r for r in self.readings if any(not self.tools.evidence[i].complete for i in r.evidence_ids)]

    def missing(self, tool: str) -> bool:
        return TOOLS[tool].source in self.down

    def _find(self, tool: str, args: BaseModel) -> Reading | None:
        return next((r for r in self.readings if r.tool == tool and r.args == args), None)


def _parse(tool: str, args: dict[str, object]) -> BaseModel | None:
    """None: a metric is wanted for a window so short that it was never read in there."""
    window = args.get("window")
    if isinstance(window, TimeWindow) and tool == "prom_query_range" and not m.grid(window, m.METRIC_GRID):
        return None
    return TOOLS[tool].args.model_validate(args)


def windows(incident: Incident) -> tuple[TimeWindow, TimeWindow]:
    """Before and during."""
    return incident.baseline, incident.window
