"""Turns raw readings into stages, and stages into a verdict on the experiment. No I/O, no Docker."""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from lab.probe import QueryCost, Reading
from lab.traffic import Publication, Read

# Set before the recorded runs and never per run. A publication is late when it takes this long until the
# last fan gets it in a feed response. Every tracked publication is followed at least this long.
LATE_SECONDS = 10.0
# Without a fault, and again after the recovery, 95 % must be this fast. A fan refreshes about once a second.
HEALTHY_SECONDS = 3.0

Validity = Literal["effective", "control", "no_impact", "indistinguishable", "environment_failure"]


@dataclass(frozen=True)
class Stage:
    name: str
    start: float
    end: float
    decided: float  # until when the publications of the stage were followed
    produce_rate: float  # events per second
    consume_rate: float
    min_members: int
    max_members: int
    max_lag: int  # events that wait for the consumer
    lag_at_end: int
    published: int
    rejected: int  # publications the api refused, or had not answered when decided
    tracked: int
    undelivered: int  # tracked, accepted, and still not in the last fan's timeline when decided
    unseen: int  # the same for the fan's feed responses
    delivery_p95: float | None  # seconds into the timeline, in Redis
    delay_p50: float | None  # seconds until a feed response had it; None: nothing tracked, which is not fast
    delay_p95: float | None
    delay_max: float | None  # with unseen > 0 the largest delays are lower bounds
    reads: int
    failed_reads: int  # refused, or not complete when decided
    read_p95_ms: float | None
    follower_queries: int | None  # None: MySQL has no statistics on this statement
    query_ms: float | None  # per follower query
    rows_per_query: float | None

    @property
    def requests_failed(self) -> bool:
        return self.rejected > 0 or self.failed_reads > 0

    @property
    def healthy(self) -> bool:
        return (
            self.delay_p95 is not None
            and self.delay_p95 <= HEALTHY_SECONDS
            and self.unseen == 0
            and self.reads > 0
            and not self.requests_failed
        )

    @property
    def late(self) -> bool:
        return self.delay_p95 is not None and self.delay_p95 >= LATE_SECONDS


def percentile(values: Sequence[float], share: float) -> float | None:
    """Nearest rank."""
    return sorted(values)[math.ceil(share * len(values)) - 1] if values else None


def undecided(publications: Sequence[Publication], reads: Sequence[Read], start: float, end: float) -> bool:
    """Whether anything that began in the stage is still on its way."""
    return any(
        not p.rejected and (p.video is None or (p.tracked and p.seen_at is None))
        for p in publications
        if start <= p.at < end
    ) or any(r.done_at is None for r in reads if start <= r.at < end)


def summarize(
    name: str,
    readings: Sequence[Reading],
    publications: Sequence[Publication],
    reads: Sequence[Read],
    queries: tuple[QueryCost | None, QueryCost | None],
    decided: float,
) -> Stage:
    first, last = readings[0], readings[-1]
    start, end = first.at, last.at
    seconds = end - start
    sent = [p for p in publications if start <= p.at < end]
    # A request without an answer is a failed request, not a slow delivery.
    accepted = [p for p in sent if p.accepted_at is not None and p.accepted_at <= decided]
    tracked = [p for p in accepted if p.tracked]

    def waits(moments: list[float | None]) -> tuple[list[float], int]:
        """What is still missing has waited until `decided`: a lower bound, so it must be long enough."""
        missing = [at is None or at > decided for at in moments]
        values = [
            (decided if gone else at) - p.at for p, at, gone in zip(tracked, moments, missing, strict=True)
        ]
        return values, sum(missing)

    deliveries, undelivered = waits([p.delivered_at for p in tracked])
    delays, unseen = waits([p.seen_at for p in tracked])
    asked = [r for r in reads if start <= r.at < end]
    complete = [r for r in asked if r.ok and r.done_at is not None and r.done_at <= decided]
    before, after = queries
    calls = after.calls - before.calls if before and after else None
    if calls is not None and calls < 0:  # the statistics were reset in between
        calls = None
    return Stage(
        name=name,
        start=start,
        end=end,
        decided=decided,
        produce_rate=(last.produced - first.produced) / seconds,
        consume_rate=(last.consumed - first.consumed) / seconds,
        min_members=min(r.members for r in readings),
        max_members=max(r.members for r in readings),
        max_lag=max(r.lag for r in readings),
        lag_at_end=last.lag,
        published=len(sent),
        rejected=len(sent) - len(accepted),
        tracked=len(tracked),
        undelivered=undelivered,
        unseen=unseen,
        delivery_p95=percentile(deliveries, 0.95),
        delay_p50=percentile(delays, 0.5),
        delay_p95=percentile(delays, 0.95),
        delay_max=max(delays, default=None),
        reads=len(asked),
        failed_reads=len(asked) - len(complete),
        read_p95_ms=percentile([r.ms for r in complete if r.ms is not None], 0.95),
        follower_queries=calls,
        query_ms=(after.ms - before.ms) / calls if before and after and calls else None,
        rows_per_query=(after.rows - before.rows) / calls if before and after and calls else None,
    )


def judge(symptom: Stage, signature: dict[str, bool] | None) -> tuple[Validity, str]:
    """signature is None in a run without a fault. The baseline was checked before."""
    if symptom.delay_p95 is None:
        return "environment_failure", "no publication was tracked"
    delay = f"p95 delay {symptom.delay_p95:.1f} s"
    if signature is None:
        return "control" if symptom.healthy else "environment_failure", f"{delay} without a fault"
    if not symptom.late:
        if symptom.requests_failed:
            counts = f"{symptom.rejected} publications and {symptom.failed_reads} reads failed"
            return "indistinguishable", f"{delay}, but {counts}"
        return "no_impact", f"{delay}, below {LATE_SECONDS:.0f} s; {symptom.unseen} publications not seen"
    if unmet := [name for name, met in signature.items() if not met]:
        return "indistinguishable", f"{delay}, but not observed: {', '.join(unmet)}"
    return "effective", delay
