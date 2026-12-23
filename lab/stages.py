"""Turns raw readings into stages, and stages into a verdict on the experiment. No I/O, no Docker."""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from lab.probe import Reading
from lab.traffic import Publication, Read

# Set before the measurements and never per run. A publication is late when its last fan waits this long.
LATE_SECONDS = 10.0
# Without a fault, and again after the recovery, 95 % of the publications must be this fast.
HEALTHY_SECONDS = 2.0

Validity = Literal["effective", "control", "no_impact", "indistinguishable", "environment_failure"]


@dataclass(frozen=True)
class Stage:
    name: str
    start: float
    end: float
    produce_rate: float  # events per second
    consume_rate: float
    min_members: int
    max_members: int
    lag_at_end: int
    published: int
    rejected: int  # publications the api did not accept
    tracked: int
    undelivered: int  # tracked and still not visible when the stage ended
    delay_p50: float | None  # seconds; None: nothing was tracked, which is not the same as fast
    delay_p95: float | None
    delay_max: float | None
    reads: int
    failed_reads: int
    read_p95_ms: float | None
    follower_queries: int
    query_ms: float | None  # per follower query
    rows_per_query: float | None

    @property
    def healthy(self) -> bool:
        return (
            self.delay_p95 is not None
            and self.delay_p95 <= HEALTHY_SECONDS
            and self.rejected == 0
            and self.reads > 0
            and self.failed_reads == 0
        )

    @property
    def late(self) -> bool:
        return self.delay_p95 is not None and self.delay_p95 >= LATE_SECONDS


def percentile(values: Sequence[float], share: float) -> float | None:
    """Nearest rank."""
    return sorted(values)[math.ceil(share * len(values)) - 1] if values else None


def summarize(
    name: str,
    readings: Sequence[Reading],
    publications: Sequence[Publication],
    reads: Sequence[Read],
    queries: tuple[dict[str, float], dict[str, float]],
) -> Stage:
    first, last = readings[0], readings[-1]
    start, end = first.at, last.at
    seconds = end - start
    sent = [p for p in publications if start <= p.at < end]
    tracked = [p for p in sent if p.tracked and not p.rejected]
    seen = [p for p in tracked if p.visible_at is not None and p.visible_at <= end]
    # One that is still missing has waited at least until now. Leaving it out would hide the worst cases.
    delays = [p.visible_at - p.at if p in seen else end - p.at for p in tracked]
    done = [r for r in reads if start <= r.at < end]
    before, after = queries
    calls = int(after["calls"] - before["calls"])
    return Stage(
        name=name,
        start=start,
        end=end,
        produce_rate=(last.produced - first.produced) / seconds,
        consume_rate=(last.consumed - first.consumed) / seconds,
        min_members=min(r.members for r in readings),
        max_members=max(r.members for r in readings),
        lag_at_end=last.lag,
        published=len(sent),
        rejected=sum(p.rejected for p in sent),
        tracked=len(tracked),
        undelivered=len(tracked) - len(seen),
        delay_p50=percentile(delays, 0.5),
        delay_p95=percentile(delays, 0.95),
        delay_max=max(delays, default=None),
        reads=len(done),
        failed_reads=sum(not r.ok for r in done),
        read_p95_ms=percentile([r.ms for r in done], 0.95),
        follower_queries=calls,
        query_ms=(after["ms"] - before["ms"]) / calls if calls else None,
        rows_per_query=(after["rows"] - before["rows"]) / calls if calls else None,
    )


def judge(symptom: Stage, signature: dict[str, bool] | None) -> tuple[Validity, str]:
    """signature is None in a run without a fault. The baseline and the recovery were checked before."""
    delay = "unknown" if symptom.delay_p95 is None else f"{symptom.delay_p95:.1f} s"
    if symptom.delay_p95 is None:
        return "environment_failure", "no publication was tracked"
    if signature is None:
        if symptom.healthy:
            return "control", f"p95 delay {delay} without a fault"
        return "environment_failure", f"p95 delay {delay} without a fault"
    if not symptom.late:
        return "no_impact", f"p95 delay {delay}, below {LATE_SECONDS:.0f} s"
    if unmet := [name for name, met in signature.items() if not met]:
        return "indistinguishable", f"p95 delay {delay}, but not observed: {', '.join(unmet)}"
    return "effective", f"p95 delay {delay}"
