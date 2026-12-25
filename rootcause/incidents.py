"""Turns a complaint or an alert into an incident: the time to look at, and the objects it may look at."""

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta

from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import Alert, Incident, IncidentRequest, Scope, Subject
from rootcause.resources import INVENTORY
from rootcause.tools.models import METRIC_GRID

SETTLED = timedelta(seconds=2)  # after which a scrape is stored for certain
SHORTEST, LONGEST = timedelta(seconds=15), timedelta(hours=1)
BASELINES = timedelta(seconds=30), timedelta(minutes=10)
BEFORE_COMPLAINT = timedelta(minutes=5)  # nobody complains the moment it begins
BEFORE_ALERT = timedelta(minutes=1)  # a rule fires on what has already been going on
SKEW = timedelta(minutes=1)  # by which the clock of a caller may be ahead


class Refused(Exception):
    """There will be no incident, or no report. The text says why."""


def windows(
    began: datetime | timedelta, before: timedelta | None, now: datetime
) -> tuple[TimeWindow, TimeWindow]:
    """The normal time to compare with, and the incident. That ends where all metrics are in."""
    settled = (now - SETTLED).timestamp()
    end = datetime.fromtimestamp(settled // METRIC_GRID * METRIC_GRID, UTC)
    start = now - began if isinstance(began, timedelta) else began
    if not SHORTEST <= end - start <= LONGEST:
        raise Refused("--since has to be between 20 seconds and one hour ago")
    shortest, longest = BASELINES
    length = before or min(max(end - start, shortest), longest)
    if not shortest <= length <= longest:
        raise Refused("--baseline has to be between 30 seconds and 10 minutes")
    return TimeWindow(start=start - length, end=start), TimeWindow(start=start, end=end)


def scope_of(name: str, subject: Subject) -> Scope:
    """Just the objects of this one complaint. Whether the caller may name them has been settled before."""
    return Scope(
        scope_ref=name,
        environment="lab",
        viewer_ids={subject.viewer_id} - {None},
        author_ids={subject.author_id} - {None},
        video_ids={subject.video_id} - {None},
        request_ids={subject.request_id} - {None},
    )


def opened(
    name: str,
    request: IncidentRequest,
    baseline: TimeWindow,
    window: TimeWindow,
    alerts: Iterable[Alert] = (),
) -> tuple[Incident, Scope]:
    incident = Incident(
        **request.model_dump(),
        incident_id=name,
        alerts=list(alerts),
        window=window,
        baseline=baseline,
        services=sorted(INVENTORY.services),
        scope_ref=name,
    )
    return incident, scope_of(name, request.subject)


def of_complaint(name: str, request: IncidentRequest, now: datetime) -> tuple[Incident, Scope]:
    if request.observed_at > now + SKEW:
        raise Refused("observed_at is in the future")
    if now - request.observed_at > LONGEST - BEFORE_COMPLAINT:
        raise Refused("observed_at is more than 55 minutes ago")
    baseline, window = windows(min(request.observed_at, now) - BEFORE_COMPLAINT, None, now)
    return opened(name, request, baseline, window)


def of_alert(name: str, alert: Alert, now: datetime) -> tuple[Incident, Scope]:
    """About a component. An alert names no user and no video, and nobody guesses whom it concerns."""
    request = IncidentRequest(entry="alert", symptom="component_alert", observed_at=now)
    # Its clock may be ahead. Of one that has been firing for longer, only the last hour can be looked at.
    began = min(max(alert.starts_at, now - LONGEST + BEFORE_ALERT), now) - BEFORE_ALERT
    baseline, window = windows(began, None, now)
    return opened(name, request, baseline, window, [alert])
