"""How well the timeline of a report dates a fault, measured against its injection. It decides nothing:
whether a sample is solved does not depend on it."""

import json
from collections import Counter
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
    done: datetime | None  # by then the worker was seen to have left; a busy one takes some seconds
    event: TimelineEvent | None  # None: the report does not show this fault in its timeline

    @property
    def fit(self) -> str:
        """Of the interval that the report names to the one in which the worker truly ended. The other faults
        show later than they happen, by the time it takes a queue to fill."""
        if self.event is None or self.done is None:
            return ""
        start, end = self.event.after, self.event.at
        if start is None or end < self.injected or start > self.done:
            return "misses"
        return "covers" if start <= self.injected and self.done <= end else "overlaps"


def dated(sample: Sample, truth: dict[str, Any]) -> Iterator[Dated]:
    report = run(STRATEGIES["search"], sample).report
    for factor in truth["injected_factors"]:
        cause, at = factor["type"], datetime.fromisoformat(factor["started_at"])
        if cause not in SIGNS:
            continue
        done = _left(sample, at) if SIGNS[cause] == (WORKER,) else None
        shown = [e for e in report.timeline if e.metric and not e.until and e.subject in SIGNS[cause]]
        # The one with the narrowest interval, as a reader would.
        best = min(shown, key=lambda e: (e.after is None, e.at - (e.after or e.at)), default=None)
        yield Dated(cause, at, done, best)


def _left(sample: Sample, stopped: datetime) -> datetime | None:
    """When Kafka first showed that all consumer groups of the worker were empty. One that is in the middle of
    a slow query leaves later than the others, and the worker ends no sooner. None: one never was."""
    groups = {r.args["group"] for r in sample.snapshot.readings if r.tool == "kafka_group_describe"}
    empty: dict[str, datetime | None] = dict.fromkeys(groups)
    for r in sorted(sample.snapshot.readings, key=lambda r: r.observed_at):
        if r.tool != "kafka_group_describe" or not r.data or r.observed_at < stopped:
            continue
        group = r.args["group"]
        empty[group] = None if r.data["members"] else empty.get(group) or r.observed_at
    times = [at for at in empty.values() if at]
    return max(times) if times and len(times) == len(groups) else None


def main() -> int:
    print(
        "sample  cause  injected (seen by Kafka)  shown between  seconds from the injection to the last  fit"
    )
    fits: Counter[str] = Counter()
    for name, sample in load().items():
        if isinstance(sample, str) or not sample.truth.causes:
            continue
        folder = truth_dir() / sample.snapshot.incident.incident_id
        for d in dated(sample, json.loads((folder / "truth.json").read_text(encoding="utf-8"))):
            done = f" ({d.done:%H:%M:%S})" if d.done else ""
            head = f"{name:<7} {d.cause:<20} {d.injected:%H:%M:%S}{done}"
            if d.event is None:
                print(f"{head}  not in the timeline")
                continue
            start = f"{d.event.after:%H:%M:%S}" if d.event.after else "unknown"
            took = (d.event.at - d.injected).total_seconds()
            print(f"{head}  {start} - {d.event.at:%H:%M:%S}  {took:5.1f}  {d.fit}")
            fits[d.fit] += bool(d.fit)
    print("stopped workers:", ", ".join(f"{fit} {count}" for fit, count in sorted(fits.items()) if fit))
    return 0
