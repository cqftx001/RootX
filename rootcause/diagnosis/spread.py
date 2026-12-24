"""Where else a stopped worker shows. It runs the consumers of all business paths, so its end is one cause,
however many symptoms it has. Asked once the cause is confirmed: this explains it, and never confirms it."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from rootcause.diagnosis import facts as f
from rootcause.diagnosis import likes
from rootcause.diagnosis.casebook import Casebook, windows
from rootcause.tools import models as m


@dataclass(frozen=True)
class Other:
    path: str  # of the plan
    group: str
    text: str
    unit: str


OTHERS = {
    "feed_missing": Other("B2", likes.GROUP, "点赞落库", "点赞消息"),
    "like_gap": Other("B1", f.GROUP, "关注流投递", "作品的分发消息"),
}
METRICS = ("group_members", "group_lag")


@dataclass(frozen=True)
class Queue:
    """Of the other path, around the stop of the worker and at the end of the window. ``waiting`` starts with
    the most there was around the stop: what had come together by then is not its doing."""

    members: tuple[float, float]
    waiting: tuple[float, float]
    already: float  # waiting while the worker was surely there
    evidence_ids: tuple[str, ...]

    @property
    def suffers(self) -> bool:
        """It had a consumer until the worker stopped, and more has been waiting since."""
        return self.members[0] > 0 == self.members[1] and self.waiting[1] > self.waiting[0]

    @property
    def mostly_older(self) -> bool:
        """More had been waiting before the stop than what has come since."""
        return self.already > self.waiting[1] - self.waiting[0]

    @property
    def unclear(self) -> bool:
        return self.members[0] > 0 == self.members[1] and 0 < self.waiting[1] <= self.waiting[0]

    @property
    def broken_before(self) -> bool:
        return self.members[0] == 0 and self.waiting[1] > 0


def gather(case: Casebook) -> None:
    """The window alone, unless the worker was down already when it began."""
    baseline, window = windows(case.incident)
    earlier = _before_the_stop(case)
    wanted = [window] if earlier is None or earlier >= window.start else [baseline, window]
    for metric in METRICS:
        for part in wanted:
            if case.tools.budget.left().calls > 0 and not case.missing("prom_query_range"):
                group = OTHERS[case.incident.symptom].group
                case.ask("prom_query_range", **f.series_args(metric, group, part))


def queue(case: Casebook) -> Queue | None:
    """None: nobody knows."""
    group, step = OTHERS[case.incident.symptom].group, timedelta(seconds=m.METRIC_GRID)
    (alive, up_ids), (members, member_ids), (waiting, waiting_ids) = (
        _values(case, metric, target)
        for metric, target in (("service_up", f.WORKER), *((metric, group) for metric in METRICS))
    )
    before = _before_the_stop(case)
    down = min((at for at in alive if before and at > before and not alive[at]), default=None)
    if before is None or down is None or not members:
        return None
    # Every metric is scraped apart, so only the next sample of the queue is surely from after the stop.
    after, end = down + step, max(members)
    if case.incident.window.end - end >= step:  # the last sample is missing
        return None
    if any(at not in members for at in (before, end)):
        return None
    if any(at not in waiting for at in (before, down, after, end)):
        return None
    ids = tuple(dict.fromkeys((*up_ids, *member_ids, *waiting_ids)))
    most = max(value for at, value in waiting.items() if before <= at <= after)
    return Queue((members[before], members[end]), (most, waiting[end]), waiting[before], ids)


def _before_the_stop(case: Casebook) -> datetime | None:
    """One sample before the last that shows the worker up. Each metric has scrapes of its own, so at the last
    one the group may be gone already."""
    up = [at for at, value in _values(case, "service_up", f.WORKER)[0].items() if value]
    return max(up) - timedelta(seconds=m.METRIC_GRID) if up else None


def _values(case: Casebook, metric: str, target: str) -> tuple[dict[datetime, float], tuple[str, ...]]:
    readings = [reading for reading in f.series(case, metric, target) if reading]
    return {s.at: s.value for reading in readings for s in reading.data.samples}, f.ids_of(*readings)
