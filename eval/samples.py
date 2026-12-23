"""Pairs each registered case with its recording and its ground truth."""

import hashlib
import json
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from eval.cases import CASES, Case
from eval.facts import LATE, LIKE_GROUP, WORKER
from lab.experiment import Params, truth_dir
from lab.recorder import SERIES_TOOL, snapshot_dir
from rootcause.contracts.base import TimeWindow
from rootcause.tools import snapshot
from rootcause.tools.models import METRIC_GRID, Series
from rootcause.tools.snapshot import Snapshot

JUDGED = ("fault", "normal")  # the verdicts the oracle has rules for


class TooEarly(Exception):
    """The recording cannot answer yet at the moment that was asked for."""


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
        if (truth["recording"] or {}).get("usable")
        and truth["expected_verdict_at_cutoff"] in JUDGED
        # Older recordings of it name an early moment at which the like was already stored.
        and (case.scenario != "like_window" or "stored_by" in truth["recording"]["first_look"])
    ]
    if not usable:
        return f"{len(runs)} runs, none usable: {', '.join(t['reason'] for t in runs)}" if runs else "not run"
    first = min(usable, key=lambda truth: truth["recording"]["as_of"])  # never the best one
    try:
        return pair(case, first, snapshot.load(snapshot_dir() / first["incident_id"]))
    except TooEarly as error:
        return str(error)


def pair(case: Case, truth: dict[str, Any], recorded: Snapshot) -> Sample:
    if recorded.manifest.snapshot_id != truth["recording"]["snapshot_id"]:
        raise ValueError(f"{case.name}: the truth belongs to another recording")
    if case.first_look:
        first = truth["recording"]["first_look"]
        seen = earlier(recorded, datetime.fromisoformat(first["as_of"]))
        return Sample(case, seen, expected(case, first["expected_verdict"], frozenset()))
    if truth["expected_verdict_at_cutoff"] not in JUDGED:
        raise ValueError(f"{case.name}: the oracle has no rules for this verdict yet")
    causes = frozenset((cause["type"], cause["target"]) for cause in truth["effective_causes"])
    return Sample(case, recorded, expected(case, truth["expected_verdict_at_cutoff"], causes))


def earlier(recorded: Snapshot, as_of: datetime) -> Snapshot:
    """The same incident as it looked at an earlier moment. The window ends where the metrics did by then: the
    recorder asks for them every few seconds only, and the last ones were not in yet."""
    if as_of > recorded.manifest.as_of:
        raise ValueError("the recording ends before this moment")
    readings = tuple(r for r in recorded.readings if max(r.observed_at, r.available_at) <= as_of)
    answers = [Series.model_validate(r.data) for r in readings if r.tool == SERIES_TOOL and r.error is None]
    there = [
        {s.at for a in answers if (a.metric, a.target) == series for s in a.samples}
        for series in (("service_up", WORKER), ("group_lag", LIKE_GROUP), ("group_members", LIKE_GROUP))
    ]
    end = max(set.intersection(*there), default=recorded.incident.window.start)
    lately = [end - timedelta(seconds=s) for s in range(0, int(LATE.total_seconds()) + 1, METRIC_GRID)]
    if min(lately) < recorded.incident.window.start or not all(
        at in found for found in there for at in lately
    ):
        raise TooEarly("the metrics of the incident were not recorded by then")
    window = TimeWindow(start=recorded.incident.window.start, end=end)
    # It must not look different from any other: only the harmless waits are asked about early.
    digest = hashlib.sha256(f"{recorded.manifest.snapshot_id} {as_of.isoformat()}".encode()).hexdigest()
    name = {"snapshot_id": f"snap_{digest[:24]}"}
    return replace(
        recorded,
        manifest=recorded.manifest.model_copy(update=name | {"as_of": as_of}),
        incident=recorded.incident.model_copy(update=name | {"window": window, "observed_at": end}),
        readings=readings,
    )


def expected(case: Case, verdict: str, causes: frozenset[tuple[str, str]]) -> Truth:
    return Truth("unknown", frozenset(), causes) if case.undecidable else Truth(verdict, causes)
