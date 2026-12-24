"""What happened when (K1 and K8 of the plan), from the readings of the run. It explains a conclusion and
never changes one: causes are confirmed in ``verify``, and none of them rests on the change log."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import fmean
from typing import Literal

from rootcause.contracts.diagnosis import BusinessState, TimelineEvent
from rootcause.diagnosis import facts as f
from rootcause.diagnosis import likes, spread
from rootcause.diagnosis.casebook import Casebook, Reading
from rootcause.tools import models as m

LASTING = f.OUTAGE_LIMIT // timedelta(seconds=m.METRIC_GRID) + 1  # samples; what is shorter may be a restart
MAX_CHANGES = 10  # the newest ones
type Abnormal = Callable[[float], bool]


@dataclass(frozen=True)
class Onset:
    """An anomaly of ten seconds or more. It began after ``after`` and was there by ``at``."""

    metric: str
    subject: str
    text: str
    at: datetime
    after: datetime | None  # None: as far back as anybody looked, it was there already
    evidence_ids: tuple[str, ...]
    until: datetime | None = None  # the last sample that shows it, unless it lasts until the end


def gather(case: Casebook) -> None:
    """Asks what only the timeline needs, once the conclusion stands: the log of changes, and enough to know
    the start of the first anomaly within ten seconds. A rate only shows it within forty."""
    _ask(case, "change_log", minutes=60)
    group = likes.GROUP if case.incident.symptom == "like_gap" else f.GROUP
    found = onsets(case)
    if found and all(onset.metric in m.RATES for onset in found):
        _ask(case, "prom_query_range", **f.series_args("group_lag", group, case.incident.window))
    for onset in onsets(case):
        if onset.after is None:  # it was there when the window opened, so when did it begin?
            _ask(
                case, "prom_query_range", **f.series_args(onset.metric, onset.subject, case.incident.baseline)
            )


def _ask(case: Casebook, tool: str, **args: object) -> None:
    if case.tools.budget.left().calls > 0 and not case.missing(tool):
        case.ask(tool, **args)


def onsets(case: Casebook) -> list[Onset]:
    """The earliest first."""
    on_likes, other = case.incident.symptom == "like_gap", spread.OTHERS[case.incident.symptom]
    group, topic = (likes.GROUP, None) if on_likes else (f.GROUP, f.TOPIC)
    arrivals = _usual(case, "produce_rate", topic) if topic else None
    consumed = _usual(case, "consume_rate", group)
    signals: list[tuple[str, str, str, Abnormal | None]] = [
        ("service_up", f.WORKER, "worker 停止响应", lambda v: v == 0),
        ("group_members", group, "消费组没有成员", lambda v: v == 0),
        # Read once the worker is known to have stopped. How long a queue of videos is normal is not, then.
        ("group_members", other.group, f"{other.text}的消费组没有成员", lambda v: v == 0),
    ]
    if topic:
        more = arrivals and (lambda v: v >= f.LIMITS.risen * arrivals)
        signals.append(("produce_rate", topic, "发布速率高于平时", more or None))
    less = consumed and (lambda v: v < f.LIMITS.slowed * consumed)
    signals.append(("consume_rate", group, "消费速率低于平时", less or None))
    if on_likes:
        signals.append(("group_lag", group, "消费组一直有点赞消息没处理完", lambda v: v > 0))
    else:
        long = arrivals and (lambda v: v >= f.BACKLOG_SECONDS * arrivals)
        text = f"队列积压超过平时 {f.BACKLOG_SECONDS} 秒的发布量"
        signals.append(("group_lag", group, text, long or None))
    if other.group == likes.GROUP:
        signals.append(("group_lag", likes.GROUP, "一直有点赞消息没处理完", lambda v: v > 0))
    found = [onset for signal in signals for onset in _of(case, *signal)]
    return sorted(found, key=lambda o: (o.at, o.subject, o.text))


def _usual(case: Casebook, metric: str, target: str) -> float | None:
    before = f.series(case, metric, target)[0]
    return fmean(s.value for s in before.data.samples) if before and f.covered(before) else None


def _of(case: Casebook, metric: str, target: str, text: str, abnormal: Abnormal | None) -> list[Onset]:
    """Every anomaly of this metric that lasted, also one that was over before the end of the window: what
    changed in between did not come before the trouble."""
    before, during = f.series(case, metric, target)
    if during is None or abnormal is None:
        return []
    asked = [reading for reading in (before, during) if reading]
    values = {sample.at: sample.value for reading in asked for sample in reading.data.samples}
    # The last normal value is that of an earlier scrape, and a rate looks back further still.
    blur = timedelta(seconds=m.SCRAPE_SECONDS + (m.RATE_SECONDS if metric in m.RATES else 0))
    runs: list[list[datetime]] = []
    for at in (at for at in sorted(values) if abnormal(values[at])):
        if runs and at - runs[-1][-1] == timedelta(seconds=m.METRIC_GRID):
            runs[-1].append(at)
        else:  # also after a gap: nobody knows what was there
            runs.append([at])
    window, found = during.args.instants, []
    for run in runs:
        if len(run) < LASTING or run[-1] < window[0]:
            continue
        # Wherever the last normal value is, this began later than that.
        normal = max(
            (at for at, value in values.items() if at < run[0] and not abnormal(value)), default=None
        )
        until = None if run[-1] == window[-1] else run[-1]
        after = normal and normal - blur
        found.append(Onset(metric, target, text, run[0], after, f.ids_of(*asked), until))
    return found


def relation(at: datetime, found: list[Onset]) -> Literal["before", "after", "unclear"]:
    """Of a change to the first anomaly. What came after it did not cause it, but may have caused a later one.
    What came before it may have nothing to do with it. The signals show one trouble or several, so all of
    them have to agree."""
    if found and at > min(onset.at for onset in found):
        return "after"
    early = bool(found) and all(onset.after and at <= onset.after for onset in found)
    return "before" if early else "unclear"


def events(case: Casebook, normal: bool = False) -> list[TimelineEvent]:
    """``normal``: nothing is wrong, so there is nothing for a change to come before or after."""
    found = onsets(case)
    anomalies = [
        TimelineEvent(
            kind="anomaly",
            at=onset.at,
            after=onset.after,
            until=onset.until,
            open_start=onset.after is None,
            metric=onset.metric,
            subject=onset.subject,
            description=onset.text,
            evidence_ids=list(onset.evidence_ids),
        )
        for onset in found
    ]
    all_events = [*_business(case), *_changes(case, None if normal and not found else found), *anomalies]
    return sorted(all_events, key=lambda e: (e.at, e.kind, e.subject, e.description))


def _business(case: Casebook) -> Iterator[TimelineEvent]:
    def event(at: datetime, state: BusinessState, subject: str, text: str, reading: Reading) -> TimelineEvent:
        ids = list(reading.evidence_ids)
        return TimelineEvent(
            kind="business", at=at, state=state, subject=subject, description=text, evidence_ids=ids
        )

    s = case.incident.subject
    pair = {"viewer_id": s.viewer_id, "author_id": s.author_id}
    video = case.look("get_video_state", video_id=s.video_id)
    if video and video.data.published_at:
        yield event(video.data.published_at, "published", f"video:{s.video_id}", "作品发布", video)
    if case.incident.symptom == "like_gap":
        waiting = case.look("get_compensation_status", video_id=s.video_id, viewer_id=s.viewer_id)
        if waiting and waiting.data.viewer_waits and waiting.data.viewer_since:
            text = "投诉人点赞，这次发送没有得到确认，查询时仍在等待重发"
            yield event(waiting.data.viewer_since, "like_unconfirmed", f"user:{s.viewer_id}", text, waiting)
        if s.viewer_id and likes.unstored(case).holds:
            look = case.look("get_like_consistency", video_id=s.video_id, viewer_id=s.viewer_id)
            text = "点赞在 Redis 里，还没有落库"
            yield event(f.seen_at(case, look), "like_unstored", f"user:{s.viewer_id}", text, look)
        return
    follow = case.look("check_follow_relation", **pair)
    if follow and follow.data.following and follow.data.since:
        yield event(follow.data.since, "followed", f"user:{s.viewer_id}", "投诉人关注作者", follow)
    inbox = case.look("check_inbox_membership", viewer_id=s.viewer_id, video_id=s.video_id)
    if inbox and f.undelivered(case).holds:
        text = "收件箱里仍然没有这条作品"
        yield event(f.seen_at(case, inbox), "undelivered", f"inbox:{s.viewer_id}", text, inbox)
    pull = case.look("check_pull_follow", **pair)
    if pull and f.author_pulls(case).holds and f.pull_entry_missing(case).holds:
        text = "拉取集合里没有这个作者"
        yield event(f.seen_at(case, pull), "pull_entry_missing", f"pull_follow:{s.viewer_id}", text, pull)


def _changes(case: Casebook, anomalies: list[Onset] | None) -> Iterator[TimelineEvent]:
    log = case.look("change_log", minutes=60)
    for change in log.data.changes[:MAX_CHANGES] if log else []:
        yield TimelineEvent(
            kind="change",
            at=change.at,
            subject=change.service,
            description=f"{change.kind}：{change.summary}",
            relation=None if anomalies is None else relation(change.at, anomalies),
            evidence_ids=list(log.evidence_ids),
        )


def omitted(case: Casebook) -> int:
    log = case.look("change_log", minutes=60)
    return max(0, len(log.data.changes) - MAX_CHANGES) if log else 0


def omission(case: Casebook) -> list[str]:
    log = case.look("change_log", minutes=60)
    if not log or not omitted(case):
        return []
    count = len(log.data.changes)
    least = "" if case.tools.evidence[log.evidence_ids[0]].complete else "至少 "
    return [f"最近 1 小时有{least or ' '}{count} 条变更，时间线只列出最新的 {MAX_CHANGES} 条"]


def unexplained(case: Casebook, confirmed: list[str]) -> list[str]:
    """A worker that stopped when the video was late already is why it is still missing, and not why it was
    late in the first place."""
    due = f.expected_by(case) if case.incident.symptom != "like_gap" else None
    stop = next((o for o in onsets(case) if o.subject == f.WORKER and not o.until), None)
    if confirmed != ["kafka.consumer_down"] or not due or not stop or not stop.after or stop.after < due:
        return []
    return ["worker 停止时，这条作品已经超过正常的送达时间；它一开始为什么没有送到，还不清楚"]
