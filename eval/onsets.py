"""How well the timeline of a report dates a fault, measured against its injection. It decides nothing:
whether a sample is solved does not depend on it."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from eval.runner import run
from eval.samples import Sample, load
from lab.experiment import truth_dir
from rootcause.contracts.diagnosis import TimelineEvent
from rootcause.diagnosis.engine import STRATEGIES

# Where a fault shows first. A stopped worker is seen itself, the others by the queue that they fill up.
WORKER = "streamhub-worker"
SIGNS = {
    "kafka.consumer_down": (WORKER,),
    "mysql.missing_index": ("streamhub-feed-fanout",),
    "traffic.surge": ("streamhub-feed-fanout", "video.published"),
}


@dataclass(frozen=True)
class Dated:
    cause: str
    injected: datetime
    done: datetime  # a busy worker ends some seconds after the signal; the same moment if nobody noted it
    event: TimelineEvent | None  # None: the report does not show this fault in its timeline

    @property
    def held(self) -> bool | None:
        """The worker ended within the interval that the report names. The other faults show later than they
        happen, by the time it takes a queue to fill."""
        if self.event is None or SIGNS[self.cause] != (WORKER,):
            return None
        start = self.event.after
        return start is not None and start <= self.done and self.injected <= self.event.at


def dated(sample: Sample, truth: dict[str, Any]) -> Iterator[Dated]:
    report = run(STRATEGIES["search"], sample).report
    for factor in truth["injected_factors"]:
        cause, at = factor["type"], datetime.fromisoformat(factor["started_at"])
        if cause not in SIGNS:
            continue
        second = truth.get("second_injection") or {}
        noted = second.get("confirmed_at") if second.get("at") == factor["started_at"] else None
        shown = [e for e in report.timeline if e.kind == "anomaly" and e.subject in SIGNS[cause]]
        # The one with the narrowest interval, as a reader would.
        best = min(shown, key=lambda e: (e.after is None, e.at - (e.after or e.at)), default=None)
        yield Dated(cause, at, datetime.fromisoformat(noted) if noted else at, best)


def main() -> int:
    print("sample  cause  injected (done)  shown between  seconds from the injection to the last  held")
    for name, sample in load().items():
        if isinstance(sample, str) or not sample.truth.causes:
            continue
        folder = truth_dir() / sample.snapshot.incident.incident_id
        for d in dated(sample, json.loads((folder / "truth.json").read_text(encoding="utf-8"))):
            head = f"{name:<7} {d.cause:<20} {d.injected:%H:%M:%S} ({d.done:%H:%M:%S})"
            if d.event is None:
                print(f"{head}  not in the timeline")
                continue
            start = f"{d.event.after:%H:%M:%S}" if d.event.after else "unknown"
            took = (d.event.at - d.injected).total_seconds()
            held = "" if d.held is None else d.held
            print(f"{head}  {start} - {d.event.at:%H:%M:%S}  {took:5.1f}  {held}")
    return 0
