"""What happened when (K1 and K8 of the plan), from the readings of the run. It explains a conclusion and
never changes one: causes are confirmed in ``verify``, and none of them rests on the change log."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from statistics import fmean

from rootcause.contracts.diagnosis import TimelineEvent
from rootcause.diagnosis import facts as f
from rootcause.diagnosis import likes
from rootcause.diagnosis.casebook import Casebook, Reading
from rootcause.tools import models as m

LASTING = f.OUTAGE_LIMIT // timedelta(seconds=m.METRIC_GRID) + 1  # samples; what is shorter may be a restart
MAX_CHANGES = 10  # the newest ones
type Abnormal = Callable[[float], bool]


@dataclass(frozen=True)
class Onset:
    """An anomaly that lasts until the end of the window. It began after ``after`` and was there by ``at``."""

    metric: str
    subject: str
    text: str
    at: datetime
    after: datetime | None  # None: as far back as anybody looked, it was there already
    evidence_ids: tuple[str, ...]


def gather(case: Casebook) -> None:
    """Asks what only the timeline needs, once the conclusion stands: the log of changes, and enough to know
    the start of the first anomaly within ten seconds. A rate only shows it within forty."""
    _ask(case, "change_log", minutes=60)
    group = likes.GROUP if case.incident.symptom == "like_gap" else f.GROUP
    start = first(onsets(case))
    if start and start.metric in m.RATES:
        _ask(case, "prom_query_range", **f.series_args("group_lag", group, case.incident.window))
    start = first(onsets(case))
    if start and start.after is None:  # it was there when the window opened, so when did it begin?
        _ask(case, "prom_query_range", **f.series_args(start.metric, start.subject, case.incident.baseline))


def _ask(case: Casebook, tool: str, **args: object) -> None:
    if case.tools.budget.left().calls > 0 and not case.missing(tool):
        case.ask(tool, **args)


def onsets(case: Casebook) -> list[Onset]:
    """The earliest first."""
    on_likes = case.incident.symptom == "like_gap"
    group, topic = (likes.GROUP, None) if on_likes else (f.GROUP, f.TOPIC)
    arrivals = _usual(case, "produce_rate", topic) if topic else None
    consumed = _usual(case, "consume_rate", group)
    signals: list[tuple[str, str, str, Abnormal | None]] = [
        ("service_up", f.WORKER, "worker 停止响应", lambda v: v == 0),
        ("group_members", group, "消费组没有成员", lambda v: v == 0),
    ]
    if topic:
        more = arrivals and (lambda v: v >= f.LIMITS.risen * arrivals)
        signals.append(("produce_rate", topic, "发布速率高于平时", more or None))
    less = consumed and (lambda v: v < f.LIMITS.slowed * consumed)
    signals.append(("consume_rate", group, "消费速率低于平时", less or None))
    if on_likes:
        signals.append(("group_lag", group, "队列里一直有点赞没有落库", lambda v: v > 0))
    else:
        long = arrivals and (lambda v: v >= f.BACKLOG_SECONDS * arrivals)
        text = f"队列积压超过平时 {f.BACKLOG_SECONDS} 秒的发布量"
        signals.append(("group_lag", group, text, long or None))
    found = [_onset(case, *signal) for signal in signals]
    return sorted((onset for onset in found if onset), key=lambda o: (o.at, o.subject, o.text))


def _usual(case: Casebook, metric: str, target: str) -> float | None:
    before = f.series(case, metric, target)[0]
    return fmean(s.value for s in before.data.samples) if before and f.covered(before) else None


def _onset(case: Casebook, metric: str, target: str, text: str, abnormal: Abnormal | None) -> Onset | None:
    before, during = f.series(case, metric, target)
    if during is None or abnormal is None:
        return None
    asked = [reading for reading in (before, during) if reading]
    values = {sample.at: sample.value for reading in asked for sample in reading.data.samples}
    # The last normal value is that of an earlier scrape, and a rate looks back further still.
    blur = timedelta(seconds=m.SCRAPE_SECONDS + (m.RATE_SECONDS if metric in m.RATES else 0))
    began, after = None, None
    lasting = 0
    for at in sorted((at for reading in asked for at in reading.args.instants), reverse=True):
        if at not in values:  # nobody knows what was there
            break
        if not abnormal(values[at]):
            after = at - blur
            break
        began, lasting = at, lasting + 1
    if began is None or lasting < LASTING:
        return None
    return Onset(metric, target, text, began, after, f.ids_of(*asked))


def relation(at: datetime, first: Onset | None) -> str | None:
    """Of a change to the first anomaly. What came after it did not cause it. What came before it may have
    nothing to do with it either."""
    if first is None:
        return None
    if at > first.at:
        return "after"
    return "before" if first.after and at <= first.after else "unclear"


def events(case: Casebook) -> list[TimelineEvent]:
    found = onsets(case)
    anomalies = [
        TimelineEvent(
            kind="anomaly",
            at=onset.at,
            after=onset.after,
            open_start=onset.after is None,
            subject=onset.subject,
            description=onset.text,
            evidence_ids=list(onset.evidence_ids),
        )
        for onset in found
    ]
    all_events = [*_business(case), *_changes(case, first(found)), *anomalies]
    return sorted(all_events, key=lambda e: (e.at, e.kind, e.subject, e.description))


def first(found: list[Onset]) -> Onset | None:
    """A rate shows the same trouble as the other signals, only blurred. So it only counts if there is nothing
    else, or if it changed for certain before the others did."""
    sharp = [onset for onset in found if onset.metric not in m.RATES]
    blurred = [onset for onset in found if onset.metric in m.RATES]
    if not sharp:
        pool = blurred
    else:
        begun = [onset.after for onset in sharp]
        pool = [o for o in blurred if None not in begun and all(o.at <= b for b in begun if b)] or sharp
    if not pool:
        return None
    bounds = [onset.after for onset in pool if onset.after]
    start = min(pool, key=lambda onset: onset.at)
    return replace(start, after=min(bounds) if len(bounds) == len(pool) else None)


def _business(case: Casebook) -> Iterator[TimelineEvent]:
    def event(at: datetime, subject: str, text: str, *readings: Reading) -> TimelineEvent:
        ids = list(f.ids_of(*readings))
        return TimelineEvent(kind="business", at=at, subject=subject, description=text, evidence_ids=ids)

    s = case.incident.subject
    pair = {"viewer_id": s.viewer_id, "author_id": s.author_id}
    video = case.look("get_video_state", video_id=s.video_id)
    if video and video.data.published_at:
        yield event(video.data.published_at, f"video:{s.video_id}", "作品发布", video)
    if case.incident.symptom == "like_gap":
        waiting = case.look("get_compensation_status", video_id=s.video_id, viewer_id=s.viewer_id)
        if waiting and waiting.data.viewer_waits and waiting.data.viewer_since:
            text = "投诉人的点赞没有发进 Kafka，开始等待重发"
            yield event(waiting.data.viewer_since, f"user:{s.viewer_id}", text, waiting)
        if s.viewer_id and likes.unstored(case).holds:
            look = case.look("get_like_consistency", video_id=s.video_id, viewer_id=s.viewer_id)
            text = "点赞在 Redis 里，还没有落库"
            yield event(f.seen_at(case, look), f"user:{s.viewer_id}", text, look)
        return
    follow = case.look("check_follow_relation", **pair)
    if follow and follow.data.following and follow.data.since:
        yield event(follow.data.since, f"user:{s.viewer_id}", "投诉人关注作者", follow)
    inbox = case.look("check_inbox_membership", viewer_id=s.viewer_id, video_id=s.video_id)
    if inbox and f.undelivered(case).holds:
        yield event(f.seen_at(case, inbox), f"inbox:{s.viewer_id}", "收件箱里仍然没有这条作品", inbox)
    pull = case.look("check_pull_follow", **pair)
    if pull and f.author_pulls(case).holds and f.pull_entry_missing(case).holds:
        yield event(f.seen_at(case, pull), f"pull_follow:{s.viewer_id}", "拉取集合里没有这个作者", pull)


def _changes(case: Casebook, anomaly: Onset | None) -> Iterator[TimelineEvent]:
    log = case.look("change_log", minutes=60)
    for change in log.data.changes[:MAX_CHANGES] if log else []:
        yield TimelineEvent(
            kind="change",
            at=change.at,
            subject=change.service,
            description=f"{change.kind}：{change.summary}",
            relation=relation(change.at, anomaly),
            evidence_ids=list(log.evidence_ids),
        )


def unexplained(case: Casebook, confirmed: list[str]) -> list[str]:
    """A worker that stopped when the video was late already is why it is still missing, and not why it was
    late in the first place."""
    due = f.expected_by(case) if case.incident.symptom != "like_gap" else None
    stop = next((o for o in onsets(case) if o.subject == f.WORKER), None)
    if confirmed != ["kafka.consumer_down"] or not due or not stop or not stop.after or stop.after < due:
        return []
    return ["worker 停止时，这条作品已经超过正常的送达时间；它一开始为什么没有送到，还不清楚"]
