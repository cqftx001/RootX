"""Exports the contracts as JSON Schema: ``python -m rootcause.contracts.schemas``."""

import json
from pathlib import Path

from pydantic import BaseModel

from rootcause.contracts.base import ToolError
from rootcause.contracts.diagnosis import EscalationReason, Hypothesis, RootCauseReport
from rootcause.contracts.evidence import Evidence
from rootcause.contracts.incident import Incident, IncidentRequest

EXPORTED: tuple[type[BaseModel], ...] = (
    IncidentRequest,
    Incident,
    Evidence,
    Hypothesis,
    EscalationReason,
    RootCauseReport,
    ToolError,
)
SCHEMA_DIR = Path(__file__).resolve().parents[2] / "docs" / "schemas"


def render() -> dict[str, str]:
    """File name to file content."""
    return {
        f"{model.__name__}.json": json.dumps(model.model_json_schema(), indent=2, ensure_ascii=False) + "\n"
        for model in EXPORTED
    }


def main() -> None:
    SCHEMA_DIR.mkdir(parents=True, exist_ok=True)
    for name, content in render().items():
        (SCHEMA_DIR / name).write_text(content, encoding="utf-8")


if __name__ == "__main__":
    main()
