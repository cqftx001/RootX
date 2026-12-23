"""Statements about a like that is missing from the user's list. StreamHub writes it to Redis and sends it
through Kafka to its worker, who stores it in MySQL. The list is read from there. As in ``facts``, unknown is
never a "no"."""

from datetime import datetime, timedelta

from rootcause.diagnosis.casebook import Casebook, Reading
from rootcause.diagnosis.facts import UNKNOWN, WORKER, Fact, lately, series_args
from rootcause.diagnosis.facts import ids_of as _ids
from rootcause.diagnosis.table import RULES

GROUP = "streamhub-like-write-behind"
STORING_LIMIT = timedelta(seconds=RULES.limits.storing_seconds)


def look(case: Casebook) -> None:
    s = case.incident.subject
    case.ask("get_video_state", video_id=s.video_id)
    case.ask("get_like_consistency", video_id=s.video_id, viewer_id=s.viewer_id)


def ask_waiting(case: Casebook) -> None:
    s = case.incident.subject
    case.ask("get_compensation_status", video_id=s.video_id, viewer_id=s.viewer_id)


def ask_group(case: Casebook) -> None:
    """The metrics know the members, too, if Kafka itself does not answer."""
    if case.ask("kafka_group_describe", group=GROUP).data is None:
        case.ask("prom_query_range", **series_args("group_members", GROUP, case.incident.window))


def ask_worker(case: Casebook) -> None:
    case.ask("prom_query_range", **series_args("service_up", WORKER, case.incident.window))


def ask_backlog(case: Casebook) -> None:
    case.ask("prom_query_range", **series_args("group_lag", GROUP, case.incident.window))


def _likes(case: Casebook) -> Reading | None:
    s = case.incident.subject
    return case.look("get_like_consistency", video_id=s.video_id, viewer_id=s.viewer_id)


def _seen_at(case: Casebook, reading: Reading) -> datetime:
    return case.tools.evidence[reading.evidence_ids[0]].observed_at


def video_is_out(case: Casebook) -> Fact:
    """The list leaves out a video that is not, and rightly so."""
    video = case.look("get_video_state", video_id=case.incident.subject.video_id)
    if video is None:
        return UNKNOWN
    out = video.data.exists and video.data.status == "PUBLISHED" and video.data.deleted_at is None
    return Fact(out, _ids(video))


def unstored(case: Casebook) -> Fact:
    """Redis has a like that MySQL lacks: the user's own, or without a user, any of the video."""
    likes = _likes(case)
    if likes is None:
        return UNKNOWN
    if case.incident.subject.viewer_id is None:
        if not likes.data.cached:  # nothing in Redis to compare with, perhaps because nothing is loaded
            return UNKNOWN
        return Fact(likes.data.cached > likes.data.stored_in_loaded, _ids(likes))
    if likes.data.viewer_stored:
        return Fact(False, _ids(likes))
    # In neither of the two: never given, withdrawn or lost, and no tool can tell which.
    return Fact(True, _ids(likes)) if likes.data.viewer_cached else UNKNOWN


def agrees(case: Casebook) -> Fact:
    """Nothing about the likes of this video is on its way: relations and counter say the same everywhere."""
    likes = _likes(case)
    if likes is None:
        return UNKNOWN
    d = likes.data
    own = d.viewer_cached in (None, d.viewer_stored)
    return Fact(own and d.cached == d.stored_in_loaded and d.stored == (d.counter or 0), _ids(likes))


def _waiting(case: Casebook) -> tuple[Reading | None, int, datetime | None]:
    """How many likes wait, and since when: that of the user who complains, or without one, those of anybody.
    Somebody else's say nothing about theirs."""
    s = case.incident.subject
    found, likes = (
        case.look("get_compensation_status", video_id=s.video_id, viewer_id=s.viewer_id),
        _likes(case),
    )
    if found is None:
        return None, 0, None
    d = found.data
    if s.viewer_id is None:
        return found, d.pending, d.oldest_at
    stored = likes.data.viewer_stored_at if likes else None
    if d.viewer_waits and stored and d.viewer_since and d.viewer_since <= stored:  # withdrawn since
        return found, 0, None
    return found, int(d.viewer_waits), d.viewer_since


def none_waiting(case: Casebook) -> Fact:
    waiting, count, _ = _waiting(case)
    return Fact(count == 0, _ids(waiting)) if waiting else UNKNOWN


def waiting_too_long(case: Casebook) -> Fact:
    """Kafka did not take a like, and sending it again has not helped within the time a like may take."""
    waiting, count, oldest = _waiting(case)
    if waiting is None or (count and oldest is None):
        return UNKNOWN
    if not count:
        return Fact(False, _ids(waiting))
    return Fact(_seen_at(case, waiting) - oldest >= STORING_LIMIT, _ids(waiting))


def waiting_explains_all(case: Casebook) -> Fact:
    """The like of the user who complains, if there is one. Otherwise, with fewer waiting than are missing,
    some are stuck elsewhere."""
    likes, (waiting, count, _) = _likes(case), _waiting(case)
    if likes is None or waiting is None:
        return UNKNOWN
    missing = 1 if case.incident.subject.viewer_id else likes.data.cached - likes.data.stored_in_loaded
    return Fact(True, _ids(likes, waiting)) if count >= missing else UNKNOWN


def _group(case: Casebook) -> Reading | None:
    return case.look("kafka_group_describe", group=GROUP)


def writer_gone(case: Casebook) -> Fact:
    if group := _group(case):
        return Fact(group.data.members == 0, _ids(group))
    series, members = lately(case, "group_members", GROUP)
    return Fact(members[-1] == 0, _ids(series)) if series else UNKNOWN


def likes_queued(case: Casebook) -> Fact:
    """Without any, the consumer is not what the like waits for."""
    if group := _group(case):
        return Fact(sum(p.lag for p in group.data.partitions) > 0, _ids(group))
    series, lag = lately(case, "group_lag", GROUP)
    return Fact(lag[-1] > 0, _ids(series)) if series else UNKNOWN


def worker_stays_down(case: Casebook) -> Fact:
    """Longer than a restart takes."""
    series, up = lately(case, "service_up", WORKER)
    return Fact(not any(up), _ids(series)) if series else UNKNOWN


def backlog_stays(case: Casebook) -> Fact:
    """Likes pass through the queue in milliseconds. If it never empties, something holds them up."""
    series, lag = lately(case, "group_lag", GROUP)
    return Fact(all(lag), _ids(series)) if series else UNKNOWN


def kafka_answers(case: Casebook) -> Fact:
    """The metrics can stand in for it, but they are up to a few seconds old."""
    group = _group(case)
    return Fact(True, _ids(group)) if group else UNKNOWN


def queue_moves(case: Casebook) -> Fact:
    """Otherwise the like may just as well be stuck in the queue."""
    gone, stays = writer_gone(case), backlog_stays(case)
    if gone.holds is False and stays.holds is False:
        return Fact(True, (*gone.evidence_ids, *stays.evidence_ids))
    return UNKNOWN


def none_waits_too(case: Casebook) -> Fact:
    """Otherwise the like may never have reached the queue. An earlier one that was withdrawn since shows that
    Kafka refused this user's changes, and says nothing about how the latest one fared."""
    none, (waiting, *_) = none_waiting(case), _waiting(case)
    withdrawn = waiting is not None and none.holds and waiting.data.viewer_waits
    return none if none.holds and not withdrawn else UNKNOWN


def seen_lately(case: Casebook) -> Fact:
    """An older look says nothing about now: the like may be stored by now, or late."""
    likes = _likes(case)
    if likes is None:
        return UNKNOWN
    return Fact(case.tools.now() - _seen_at(case, likes) < STORING_LIMIT, _ids(likes))


def recheck_at(case: Casebook) -> datetime:
    """By then a like that is still missing is late, whenever it was given."""
    return case.tools.now() + STORING_LIMIT
