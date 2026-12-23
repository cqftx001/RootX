"""Pairs each registered case with its recording and its ground truth."""

import json
from dataclasses import asdict, dataclass
from typing import Any

from eval.cases import CASES, Case
from lab.experiment import Params, truth_dir
from lab.recorder import snapshot_dir
from rootcause.tools import snapshot
from rootcause.tools.snapshot import Snapshot

JUDGED = ("fault", "normal")  # the verdicts the oracle has rules for


@dataclass(frozen=True)
class Truth:
    verdict: str
    causes: frozenset[tuple[str, str]]
    possible: frozenset[tuple[str, str]] = frozenset()  # true, but not provable with what is hidden


@dataclass(frozen=True)
class Sample:
    case: Case
    snapshot: Snapshot
    truth: Truth


def load() -> dict[str, Sample | str]:
    """By case. A text instead of a sample says why there is none."""
    found = [json.loads(file.read_text(encoding="utf-8")) for file in truth_dir().glob("*/truth.json")]
    return {case.name: _find(case, found) for case in CASES}


def _find(case: Case, truths: list[dict[str, Any]]) -> Sample | str:
    wanted = (case.scenario, asdict(Params(**case.params, record=True)))
    # An older truth lacks the parameters that were added since. They had their default then.
    runs = [t for t in truths if (t["scenario"], asdict(Params(**t["params"]))) == wanted]
    usable = [
        truth
        for truth in runs
        if (truth["recording"] or {}).get("usable") and truth["expected_verdict_at_cutoff"] in JUDGED
    ]
    if not usable:
        return f"{len(runs)} runs, none usable: {', '.join(t['reason'] for t in runs)}" if runs else "not run"
    first = min(usable, key=lambda truth: truth["recording"]["as_of"])  # never the best one
    return pair(case, first, snapshot.load(snapshot_dir() / first["incident_id"]))


def pair(case: Case, truth: dict[str, Any], recorded: Snapshot) -> Sample:
    if recorded.manifest.snapshot_id != truth["recording"]["snapshot_id"]:
        raise ValueError(f"{case.name}: the truth belongs to another recording")
    if truth["expected_verdict_at_cutoff"] not in JUDGED:
        raise ValueError(f"{case.name}: the oracle has no rules for this verdict yet")
    causes = frozenset((cause["type"], cause["target"]) for cause in truth["effective_causes"])
    return Sample(case, recorded, expected(case, truth["expected_verdict_at_cutoff"], causes))


def expected(case: Case, verdict: str, causes: frozenset[tuple[str, str]]) -> Truth:
    return Truth("unknown", frozenset(), causes) if case.undecidable else Truth(verdict, causes)
