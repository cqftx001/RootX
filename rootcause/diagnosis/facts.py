"""Statements about an incident that evidence can prove or disprove. ``holds`` is None as long as nobody
knows: a missing answer is never a "no".
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from statistics import fmean

from rootcause.contracts.base import TimeWindow
from rootcause.diagnosis import queries
from rootcause.diagnosis.casebook import Casebook, Reading, windows
from rootcause.diagnosis.table import RULES
from rootcause.tools import models as m

GROUP, TOPIC, WORKER = "streamhub-feed-fanout", "video.published", "streamhub-worker"
FOLLOW_GROUP = "streamhub-feed-follow"
FOLLOWERS = "user_follow"
# How the fan-out finds an author's fans, word for word: a slow query that it never runs delays no video.
FOLLOWER_PAGE = (
    "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ?"
    " AND `follower_id` > ? ORDER BY `follower_id` LIMIT ?"
)
PAGE = queries.Lookup(FOLLOWERS, ("followee_id",), ("follower_id",), ("follower_id",))

LIMITS = RULES.limits
DELIVERY_LIMIT = timedelta(seconds=LIMITS.delivery_seconds)
OUTAGE_LIMIT = timedelta(seconds=LIMITS.outage_seconds)
BACKLOG_SECONDS = 5  # of normal traffic: less may be waiting at any time
INBOX_SIZE = 1000  # StreamHub keeps the newest entries of an inbox, and never expires them


@dataclass(frozen=True)
class Fact:
    holds: bool | None
    evidence_ids: tuple[str, ...] = ()


UNKNOWN = Fact(None)
type Judge = Callable[[Casebook], Fact]


def negated(judge: Judge) -> Judge:
    def judge_not(case: Casebook) -> Fact:
        fact = judge(case)
        return Fact(None if fact.holds is None else not fact.holds, fact.evidence_ids)

    return judge_not


def ids_of(*readings: Reading) -> tuple[str, ...]:
    return tuple(i for reading in readings for i in reading.evidence_ids)


# ---- the video, the viewer and the author ----


def _subject(case: Casebook) -> tuple[Reading | None, ...]:
    """Video, relation, mode, inbox, outbox, pull set: whatever of it was asked."""
    s = case.incident.subject
    pair = {"viewer_id": s.viewer_id, "author_id": s.author_id}
    return (
        case.look("get_video_state", video_id=s.video_id),
        case.look("check_follow_relation", **pair),
        case.look("get_fanout_mode", author_id=s.author_id),
        case.look("check_inbox_membership", viewer_id=s.viewer_id, video_id=s.video_id),
        case.look("check_outbox_membership", author_id=s.author_id, video_id=s.video_id),
        case.look("check_pull_follow", **pair),
    )


def mode(case: Casebook) -> str | None:
    """None while it is unknown, and during an upgrade, when both copies disagree."""
    reading = _subject(case)[2]
    if reading is None or reading.data.cached_mode not in (None, reading.data.stored_mode):
        return None
    return reading.data.stored_mode


def entitled(case: Casebook) -> Fact:
    """The video is out, and the viewer follows its author."""
    video, relation = _subject(case)[:2]
    if video is None or relation is None:
        return UNKNOWN
    public = video.data.exists and video.data.status == "PUBLISHED" and video.data.deleted_at is None
    same = video.data.author_id == case.incident.subject.author_id
    return Fact(public and same and relation.data.following, ids_of(video, relation))


def asked_for_newest(case: Casebook) -> Fact:
    """An older page leaves the newest videos out, and rightly so."""
    context = case.incident.context
    return Fact(context.refresh is True and context.cursor is None)


def undelivered(case: Casebook) -> Fact:
    """The fan-out should have put the video into this inbox by now, and it is not there."""
    return _awaited(case)[0]


def due_at(case: Casebook) -> datetime | None:
    """Until then a missing video is no fault. None: it is not being waited for."""
    fact, limit = _awaited(case)
    return limit if fact.holds is False else None


def expected_by(case: Casebook) -> datetime | None:
    """When a healthy fan-out would have delivered the video, whether it has or not."""
    return _awaited(case)[1]


def _awaited(case: Casebook) -> tuple[Fact, datetime | None]:
    video, relation, author, inbox, *_ = _subject(case)
    due = entitled(case)
    if not due.holds or video is None or relation is None or author is None or inbox is None:
        return UNKNOWN, None
    if mode(case) is None:
        return UNKNOWN, None
    ids = (*due.evidence_ids, *ids_of(author, inbox))
    if mode(case) == "PULL" or inbox.data.present:
        return Fact(False, ids), None
    published = video.data.published_at
    full = inbox.data.size >= INBOX_SIZE
    trimmed = full and inbox.data.oldest_at and published and published < inbox.data.oldest_at
    # Never sent to the fan-out, or published before the viewer followed: other paths, other faults.
    since = relation.data.since
    elsewhere = video.data.dispatch_pending or (since and published and since > published)
    if published is None or trimmed or elsewhere:
        return UNKNOWN, None
    # Due before anything was wrong: what is broken now is not what kept it back then.
    if published + DELIVERY_LIMIT < case.incident.window.start:
        return UNKNOWN, None
    # The age at the time of the look, not of the complaint: those are different moments.
    looked = case.tools.evidence[inbox.evidence_ids[0]].observed_at
    return Fact(looked - published >= DELIVERY_LIMIT, ids), published + DELIVERY_LIMIT


def served_by_pull(case: Casebook) -> Fact:
    """A PULL author's video belongs in the outbox. That the inbox lacks it is how it should be."""
    _, _, author, _, outbox, pull = _subject(case)
    due = entitled(case)
    if not due.holds or author is None or outbox is None or pull is None or mode(case) != "PULL":
        return UNKNOWN
    return Fact(outbox.data.present and pull.data.present, (*due.evidence_ids, *ids_of(author, outbox, pull)))


def author_pulls(case: Casebook) -> Fact:
    author = _subject(case)[2]
    return Fact(mode(case) == "PULL", ids_of(author)) if author and mode(case) else UNKNOWN


def in_outbox(case: Casebook) -> Fact:
    outbox = _subject(case)[4]
    return Fact(outbox.data.present, ids_of(outbox)) if outbox else UNKNOWN


def pull_entry_missing(case: Casebook) -> Fact:
    pull = _subject(case)[5]
    return Fact(not pull.data.present, ids_of(pull)) if pull else UNKNOWN


def follow_settled(case: Casebook) -> Fact:
    """The set of PULL authors follows the relation in MySQL with a delay. Just after a follow it may still
    lack the author without anything being wrong."""
    relation, pull = _subject(case)[1], _subject(case)[5]
    if relation is None or pull is None or relation.data.since is None:
        return UNKNOWN
    settled = seen_at(case, pull) - relation.data.since >= timedelta(seconds=LIMITS.settling_seconds)
    return Fact(settled, ids_of(relation, pull))


def seen_at(case: Casebook, reading: Reading) -> datetime:
    return case.tools.evidence[reading.evidence_ids[0]].observed_at


def ask_follow(case: Casebook) -> None:
    """Whether the worker has seen the follow at all."""
    if args := _follow_args(case):
        case.ask("kafka_group_describe", **args)


def _follow_args(case: Casebook) -> dict[str, object] | None:
    relation = _subject(case)[1]
    if relation is None or relation.data.since is None:
        return None
    return {
        "group": FOLLOW_GROUP,
        "viewer_id": case.incident.subject.viewer_id,
        "author_id": case.incident.subject.author_id,
        "since": relation.data.since,
    }


def follow_not_held_up(case: Casebook) -> Fact:
    """Neither unsent nor in the queue. Otherwise the set lacks the author because the follow has not come
    through yet, which is another fault."""
    relation, pull, args = _subject(case)[1], _subject(case)[5], _follow_args(case)
    group = case.look("kafka_group_describe", **args) if args else None
    if relation is None or relation.data.events_unsent is None:
        return UNKNOWN
    if relation.data.events_unsent:
        return Fact(False, ids_of(relation))
    if group is None or group.data.event_waits is None:
        return UNKNOWN
    if group.data.event_waits:
        return Fact(False, ids_of(relation, group))
    # Read in another order, it may have come through in between, or have been taken back.
    if pull is None or not seen_at(case, group) <= seen_at(case, pull) <= seen_at(case, relation):
        return UNKNOWN
    return Fact(True, ids_of(relation, group))


def not_in_inbox(case: Casebook) -> Fact:
    inbox = _subject(case)[3]
    return Fact(not inbox.data.present, ids_of(inbox)) if inbox else UNKNOWN


def waits_in_outbox(case: Casebook) -> Fact:
    """The fan-out has done its part for a PULL author, so nothing in it can be the reason."""
    pulls, there = author_pulls(case), in_outbox(case)
    if pulls.holds is None or there.holds is None:
        return UNKNOWN
    return Fact(pulls.holds and there.holds, (*pulls.evidence_ids, *there.evidence_ids))


# ---- the fan-out consumer ----


def ask_group(case: Casebook) -> None:
    case.ask("kafka_group_describe", **_group_args(case))


def _group_args(case: Casebook) -> dict[str, object]:
    """Also how far it is with the video of the complaint, once the time of its publication is known."""
    video = _subject(case)[0]
    if video is None or video.data.published_at is None:
        return {"group": GROUP}
    return {"group": GROUP, "video_id": case.incident.subject.video_id, "since": video.data.published_at}


def _group(case: Casebook) -> Reading | None:
    return case.look("kafka_group_describe", **_group_args(case))


def consumer_gone(case: Casebook) -> Fact:
    group = _group(case)
    return Fact(group.data.members == 0, ids_of(group)) if group else UNKNOWN


def still_queued(case: Casebook) -> Fact:
    """The fan-out has not got to the video of the complaint. If it has, neither its pace nor its absence is
    what keeps the video back, however long the queue is by now."""
    video, group = _subject(case)[0], _group(case)
    if video is None or video.data.dispatch_pending or group is None or group.data.event_waits is None:
        return UNKNOWN
    return Fact(group.data.event_waits, ids_of(video, group))


def consumer_checked(case: Casebook) -> Fact:
    """There or not: only then is it known whether the slow query shares the blame."""
    gone = consumer_gone(case)
    return Fact(None if gone.holds is None else True, gone.evidence_ids)


def worker_stopped(case: Casebook) -> Fact:
    """Down at some point is not down now, and down for a moment may be a restart."""
    series, up = lately(case, "service_up", WORKER)
    if series is None or (any(up) and not up[-1]):
        return UNKNOWN
    return Fact(not up[-1], ids_of(series))


def lately(case: Casebook, metric: str, target: str) -> tuple[Reading | None, list[float]]:
    """The samples of the last seconds of the window. None if one of them is missing."""
    series = case.look("prom_query_range", **series_args(metric, target, case.incident.window))
    if series is None:
        return None, []
    count = OUTAGE_LIMIT // timedelta(seconds=m.METRIC_GRID) + 1
    wanted = series.args.instants[-count:]
    values = {sample.at: sample.value for sample in series.data.samples}
    if len(wanted) < count or any(at not in values for at in wanted):
        return None, []
    return series, [values[at] for at in wanted]


def series_args(metric: str, target: str, window: TimeWindow) -> dict[str, object]:
    """In the finest steps there are: coarser ones may miss the end of the window, where it matters most."""
    return {"metric": metric, "target": target, "window": window, "step_seconds": m.METRIC_GRID}


def series(case: Casebook, metric: str, target: str) -> tuple[Reading | None, Reading | None]:
    before, during = (
        case.look("prom_query_range", **series_args(metric, target, window))
        for window in windows(case.incident)
    )
    return before, during


def _change(case: Casebook, metric: str, target: str) -> tuple[float | None, tuple[str, ...]]:
    before, during = series(case, metric, target)
    if before is None or during is None or not (covered(before) and covered(during)):
        return None, ()
    normal = fmean(s.value for s in before.data.samples)
    now = fmean(s.value for s in during.data.samples)
    return (now / normal if normal else None), ids_of(before, during)


def covered(series: Reading) -> bool:
    return len(series.data.samples) >= LIMITS.covered * len(series.args.instants)


def _compared(metric: str, target: str, test: Callable[[float], bool]) -> Judge:
    def judge(case: Casebook) -> Fact:
        ratio, ids = _change(case, metric, target)
        return UNKNOWN if ratio is None else Fact(test(ratio), ids)

    return judge


arrivals_rose = _compared("produce_rate", TOPIC, lambda ratio: ratio >= LIMITS.risen)
arrivals_surged = _compared("produce_rate", TOPIC, lambda ratio: ratio >= LIMITS.surged)
consumption_fell = _compared("consume_rate", GROUP, lambda ratio: ratio < LIMITS.slowed)
consumption_held = _compared("consume_rate", GROUP, lambda ratio: ratio >= 1)


def ask_restarts(case: Casebook) -> None:
    """Whether the queue was short after a restart that may be ruled out. Without one, nobody has to know."""
    if _settled_restarts(case) and case.tools.budget.left().calls > 0:
        case.ask("prom_query_range", **series_args("group_lag", GROUP, case.incident.baseline))


def harmless_restarts(case: Casebook) -> tuple[list[datetime], tuple[str, ...]] | None:
    """The restarts of the worker in the log, if they are not to blame, and what shows that: the group has
    members, kept up with the arrivals after the last one and left no backlog, and was no slower during the
    incident. So whatever an earlier one did was over by then as well."""
    restarts = _settled_restarts(case)
    log = case.look("change_log", minutes=60)
    arrived, consumed, queued = (
        series(case, metric, target)[0]
        for metric, target in (("produce_rate", TOPIC), ("consume_rate", GROUP), ("group_lag", GROUP))
    )
    gone, held = consumer_gone(case), consumption_held(case)
    if not restarts or gone.holds is not False or not held.holds:
        return None
    if any(reading is None or not covered(reading) for reading in (arrived, consumed, queued)):
        return None
    if len(queued.data.samples) < len(queued.args.instants):  # the one that is missing may be the longest
        return None
    usual, handled = (fmean(s.value for s in r.data.samples) for r in (arrived, consumed))
    backlog = max(s.value for s in queued.data.samples)
    if not usual or handled < LIMITS.slowed * usual or backlog >= BACKLOG_SECONDS * usual:
        return None
    return restarts, (*ids_of(log, arrived, queued), *gone.evidence_ids, *held.evidence_ids)


def _settled_restarts(case: Casebook) -> list[datetime]:
    """In the order of time. None, unless all of them were over before all that is compared here: the first
    rates of a window still look back. Any other change may have made the worker slower for good."""
    log = case.look("change_log", minutes=60)
    entries = log.data.changes if log else []
    restarts = sorted(change.at for change in entries if (change.service, change.kind) == (WORKER, "restart"))
    blur = timedelta(seconds=m.SCRAPE_SECONDS + m.RATE_SECONDS)
    return restarts if restarts and restarts[-1] + blur <= case.incident.baseline.start else []


def usual_arrivals_known(case: Casebook) -> bool:
    usual = series(case, "produce_rate", TOPIC)[0]
    return usual is not None and covered(usual)


def backlog_grew(case: Casebook) -> Fact:
    """By some seconds of normal traffic at least."""
    lag, normal = series(case, "group_lag", GROUP)[1], series(case, "produce_rate", TOPIC)[0]
    if lag is None or normal is None or not (covered(lag) and covered(normal)):
        return UNKNOWN
    grown = lag.data.samples[-1].value - lag.data.samples[0].value
    usual = fmean(s.value for s in normal.data.samples)
    return Fact(grown >= BACKLOG_SECONDS * usual, ids_of(lag, normal))


# ---- its database ----


def follower_page(case: Casebook) -> str | None:
    """The digest of the query that reads an author's followers: the busiest one, if it comes in variants."""
    readings = queries.statements(case)
    pages = _pages(readings[1]) if readings else {}
    return max(pages.values(), key=lambda row: (row.executions, row.digest_id)).digest_id if pages else None


def _pages(reading: Reading) -> dict[str, m.DigestStat]:
    rows = reading.data.digests
    return {row.digest_id: row for row in rows if row.statement == FOLLOWER_PAGE and row.executions}


def _page_change(case: Casebook) -> tuple[queries.Change | None, tuple[str, ...]]:
    """Of one and the same variant: two of them differ in cost without anything being wrong."""
    readings, digest = queries.statements(case), follower_page(case)
    changed = queries.change(case, digest) if digest else None
    return changed, ids_of(*readings) if readings and changed else ()


def page_degraded(case: Casebook) -> Fact:
    changed, ids = _page_change(case)
    return Fact(changed.degraded, ids) if changed else UNKNOWN


def page_unchanged(case: Casebook) -> Fact:
    changed, ids = _page_change(case)
    return Fact(changed.rows < LIMITS.similar, ids) if changed else UNKNOWN


def index_missing(case: Casebook) -> Fact:
    """Whatever the indexes are called: what counts is where they begin."""
    indexes = queries.indexes_of(case, FOLLOWERS)
    return Fact(PAGE.lacks(indexes.data.indexes), ids_of(indexes)) if indexes else UNKNOWN


def page_avoids_index(case: Casebook) -> Fact:
    digest = follower_page(case)
    plan = queries.during(case, case.look("mysql_explain", digest_id=digest)) if digest else None
    indexes = queries.indexes_of(case, FOLLOWERS)
    keys = [a.key for a in plan.data.accesses if a.table == FOLLOWERS] if plan else []
    if not plan or not indexes or not keys or any(key and key not in indexes.data.indexes for key in keys):
        return UNKNOWN  # of an index that is not in the list nobody knows where it begins
    helped = any(key and PAGE.led_by(indexes.data.indexes[key]) for key in keys)
    return Fact(not helped, ids_of(plan, indexes))
