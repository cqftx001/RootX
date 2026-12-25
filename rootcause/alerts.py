"""Asks Prometheus which alerts fire. One firing of one alert is one incident, however often it is seen.

A firing lasts until Prometheus has answered for some minutes without the alert. The start that Prometheus
gives does not tell firings apart: after a restart it forgets since when a short-lived rule has been true.

Alerts at the same time stay apart: that they have one cause is for the diagnosis or a person to say.
"""

import hashlib
import json
import logging
import math
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from pydantic import BaseModel, ValidationError

from rootcause.contracts.incident import Alert
from rootcause.incidents import of_alert
from rootcause.resources import INVENTORY
from rootcause.store import Store

log = logging.getLogger(__name__)
NAME = "alertname"
GAP = timedelta(minutes=2)  # without an answer for longer, nobody knows what was missing


class _Reported(BaseModel):
    labels: dict[str, str]
    state: Any = None  # looked at one by one: an odd alert must not hide the others
    activeAt: Any = None
    value: Any = None


class _Alerts(BaseModel):
    alerts: list[_Reported]


class _Answer(BaseModel):
    status: str
    data: _Alerts


@dataclass(frozen=True)
class Firing:
    alert: Alert | None  # None: it is pending, or it cannot be read
    target: str
    key: str  # of the alert, not of this firing
    pending: bool = False  # which files nothing, but after a restart what fires is pending first


def target_of(labels: dict[str, str]) -> str | None:
    """The registered component that the alert is about."""
    group, service = labels.get("consumergroup"), labels.get("service")
    if group in INVENTORY.consumer_groups:
        return group
    return service if group is None and service in INVENTORY.services else None


def firing(answer: object) -> list[Firing]:
    """Those that are about something this agent knows, and fire or are about to."""
    found = []
    for reported in _Answer.model_validate(answer).data.alerts:
        target = target_of(reported.labels)
        if target is None or reported.state == "inactive":
            continue
        fingerprint = hashlib.sha256(json.dumps(reported.labels, sort_keys=True).encode()).hexdigest()
        found.append(Firing(_read(reported), target, f"{fingerprint}|{target}", reported.state == "pending"))
    return found


def _read(reported: _Reported) -> Alert | None:
    try:
        value = float(reported.value)
    except (TypeError, ValueError):
        value = math.nan
    if reported.state != "firing" or any("\0" in part for pair in reported.labels.items() for part in pair):
        return None
    try:
        return Alert(
            name=reported.labels.get(NAME, ""),
            labels=reported.labels,
            starts_at=reported.activeAt,
            value=value if math.isfinite(value) else None,  # a rule may well divide by zero
        )
    except ValidationError:
        return None


class AlertWatch:
    def __init__(
        self,
        store: Store,
        prometheus_url: str,
        every: float,
        quiet: timedelta = timedelta(minutes=5),
        http: httpx.Client | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.answered_at: datetime | None = None  # by Prometheus, and stored
        self._store = store
        self._url = f"{prometheus_url.rstrip('/')}/api/v1/alerts"
        self._every = every
        self._quiet = quiet
        self._gap = max(timedelta(seconds=3 * every), GAP)
        self._http = http or httpx.Client(timeout=5)
        self._now = now
        self._stop = threading.Event()

    def poll(self) -> int:
        """How many incidents are new."""
        asked = self._now()
        response = self._http.get(self._url)
        response.raise_for_status()
        current = firing(response.json())
        new = 0
        for one in current:
            if one.alert is None:
                if not one.pending:
                    log.warning("an alert about %s cannot be read", one.target)
                continue
            incident, scope = of_alert(str(uuid.uuid4()), one.alert, asked)
            filed, fresh = self._store.file_alert(incident, scope, one.key, asked)
            if fresh:
                new += 1
                name = filed.incident.incident_id
                log.info("incident=%s alert=%s target=%s", name, one.alert.name, one.target)
        self._store.answered([one.key for one in current], asked, self._quiet, self._gap)
        self.answered_at = asked
        return new

    def run(self) -> None:
        """Until ``stop``. A failure is not "no alert": nothing ends by it, and /healthz tells how old
        the last answer is."""
        while not self._stop.is_set():
            try:
                self.poll()
            except Exception as error:  # whatever it is, the next answer may be fine
                log.warning("alerts not read: %s", type(error).__name__)
            self._stop.wait(self._every)

    def stop(self) -> None:
        self._stop.set()
