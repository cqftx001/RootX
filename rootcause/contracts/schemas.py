"""Exports the contracts as JSON Schema: ``python -m rootcause.contracts.schemas``."""

import json
from pathlib import Path

from pydantic import BaseModel, JsonValue

from rootcause.contracts.base import ToolError, ToolResult
from rootcause.contracts.diagnosis import EscalationReason, Hypothesis, RootCauseReport
from rootcause.contracts.evidence import Evidence
from rootcause.contracts.incident import Incident, IncidentRequest
from rootcause.contracts.snapshot import SnapshotIncident, SnapshotManifest, SnapshotReading

EXPORTED: dict[str, type[BaseModel]] = {
    "IncidentRequest": IncidentRequest,
    "Incident": Incident,
    "Evidence": Evidence,
    "Hypothesis": Hypothesis,
    "EscalationReason": EscalationReason,
    "RootCauseReport": RootCauseReport,
    "SnapshotIncident": SnapshotIncident,
    "SnapshotManifest": SnapshotManifest,
    "SnapshotReading": SnapshotReading,
    "ToolError": ToolError,
    "ToolResult": ToolResult[JsonValue],  # the envelope; each tool adds its own data type
}
SCHEMA_DIR = Path(__file__).resolve().parents[2] / "docs" / "schemas"


def render() -> dict[str, str]:
    """File name to file content."""
    return {
        f"{name}.json": json.dumps(model.model_json_schema(), indent=2, ensure_ascii=False) + "\n"
        for name, model in EXPORTED.items()
    }


def main() -> None:
    SCHEMA_DIR.mkdir(parents=True, exist_ok=True)
    for name, content in render().items():
        (SCHEMA_DIR / name).write_text(content, encoding="utf-8")


if __name__ == "__main__":
    main()
