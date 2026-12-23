"""Statements about a like that is missing from the user's list. StreamHub writes it to Redis and sends it
through Kafka to its worker, who stores it in MySQL. The list is read from there. As in ``facts``, unknown is
never a "no"."""

from datetime import datetime, timedelta

from rootcause.diagnosis.casebook import Casebook, Reading
from rootcause.diagnosis.facts import UNKNOWN, WORKER, Fact, series_args
from rootcause.diagnosis.facts import ids_of as _ids
from rootcause.tools import models as m

GROUP = "streamhub-like-write-behind"
# Healthy likes were stored within 0.1 seconds, and after a routine restart of the worker within 4.
STORING_LIMIT = timedelta(seconds=10)


def look(case: Casebook) -> None:
    s = case.incident.subject
    case.ask("get_video_state", video_id=s.video_id)
    case.ask("get_like_consistency", video_id=s.video_id, viewer_id=s.viewer_id)


def ask_waiting(case: Casebook) -> None:
    case.ask("get_compensation_status", video_id=case.incident.subject.video_id)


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


def _waiting(case: Casebook) -> Reading | None:
    return case.look("get_compensation_status", video_id=case.incident.subject.video_id)


def none_waiting(case: Casebook) -> Fact:
    waiting = _waiting(case)
    return Fact(waiting.data.pending == 0, _ids(waiting)) if waiting else UNKNOWN


def waiting_too_long(case: Casebook) -> Fact:
    """Kafka did not take a like, and sending it again has not helped within the time a like may take."""
    waiting = _waiting(case)
    if waiting is None or (waiting.data.pending and waiting.data.oldest_at is None):
        return UNKNOWN
    if not waiting.data.pending:
        return Fact(False, _ids(waiting))
    return Fact(_seen_at(case, waiting) - waiting.data.oldest_at >= STORING_LIMIT, _ids(waiting))


def waiting_explains_all(case: Casebook) -> Fact:
    """The table does not say whose likes wait. With fewer than are missing, the user's may be stuck
    elsewhere."""
    likes, waiting = _likes(case), _waiting(case)
    if likes is None or waiting is None:
        return UNKNOWN
    missing = likes.data.cached - likes.data.stored_in_loaded
    return Fact(True, _ids(likes, waiting)) if waiting.data.pending >= missing else UNKNOWN


def _group(case: Casebook) -> Reading | None:
    return case.look("kafka_group_describe", group=GROUP)


def writer_gone(case: Casebook) -> Fact:
    if group := _group(case):
        return Fact(group.data.members == 0, _ids(group))
    series, members = _lately(case, "group_members", GROUP)
    return Fact(members[-1] == 0, _ids(series)) if series else UNKNOWN


def likes_queued(case: Casebook) -> Fact:
    """Without any, the consumer is not what the like waits for."""
    if group := _group(case):
        return Fact(sum(p.lag for p in group.data.partitions) > 0, _ids(group))
    series, lag = _lately(case, "group_lag", GROUP)
    return Fact(lag[-1] > 0, _ids(series)) if series else UNKNOWN


def _lately(case: Casebook, metric: str, target: str) -> tuple[Reading | None, list[float]]:
    """The samples of the last seconds of the window. None if one of them is missing."""
    series = case.look("prom_query_range", **series_args(metric, target, case.incident.window))
    if series is None:
        return None, []
    count = STORING_LIMIT // timedelta(seconds=m.METRIC_GRID) + 1
    wanted = series.args.instants[-count:]
    values = {sample.at: sample.value for sample in series.data.samples}
    if len(wanted) < count or any(at not in values for at in wanted):
        return None, []
    return series, [values[at] for at in wanted]


def worker_stays_down(case: Casebook) -> Fact:
    """Longer than a restart takes."""
    series, up = _lately(case, "service_up", WORKER)
    return Fact(not any(up), _ids(series)) if series else UNKNOWN


def backlog_stays(case: Casebook) -> Fact:
    """Likes pass through the queue in milliseconds. If it never empties, something holds them up."""
    series, lag = _lately(case, "group_lag", GROUP)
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
    """Otherwise the like may never have reached the queue."""
    none = none_waiting(case)
    return none if none.holds else UNKNOWN


def seen_lately(case: Casebook) -> Fact:
    """An older look says nothing about now: the like may be stored by now, or late."""
    likes = _likes(case)
    if likes is None:
        return UNKNOWN
    return Fact(case.tools.now() - _seen_at(case, likes) < STORING_LIMIT, _ids(likes))


def recheck_at(case: Casebook) -> datetime:
    """By then a like that is still missing is late, whenever it was given."""
    return case.tools.now() + STORING_LIMIT
