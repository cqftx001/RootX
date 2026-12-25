"""Asks Prometheus which alerts fire. One firing of one alert is one incident, however often it is seen.

Alerts at the same time stay apart: that they have one cause is for the diagnosis or a person to say.
"""

import hashlib
import json
import logging
import threading
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout
from pydantic import BaseModel

from rootcause.contracts.incident import Alert
from rootcause.incidents import of_alert
from rootcause.resources import INVENTORY
from rootcause.store import Store

log = logging.getLogger(__name__)
NAME = "alertname"


class _Reported(BaseModel):
    labels: dict[str, str]
    state: str
    activeAt: datetime
    value: float | None = None


class _Alerts(BaseModel):
    alerts: list[_Reported]


class _Answer(BaseModel):
    status: str
    data: _Alerts


@dataclass(frozen=True)
class Firing:
    alert: Alert
    target: str
    key: str


def target_of(labels: dict[str, str]) -> str | None:
    """The registered component that the alert is about."""
    group, service = labels.get("consumergroup"), labels.get("service")
    if group in INVENTORY.consumer_groups:
        return group
    return service if group is None and service in INVENTORY.services else None


def firing(answer: object) -> list[Firing]:
    """Those that fire and are about something this agent knows."""
    found = []
    for reported in _Answer.model_validate(answer).data.alerts:
        if reported.state != "firing":
            continue
        target, name = target_of(reported.labels), reported.labels.get(NAME)
        if target is None or not name:
            log.info("an alert is about nothing that is registered")
            continue
        alert = Alert(name=name, labels=reported.labels, starts_at=reported.activeAt, value=reported.value)
        fingerprint = hashlib.sha256(json.dumps(reported.labels, sort_keys=True).encode()).hexdigest()
        found.append(Firing(alert, target, f"{fingerprint}|{target}|{alert.starts_at.isoformat()}"))
    return found


class AlertWatch:
    def __init__(
        self,
        store: Store,
        prometheus_url: str,
        every: float,
        http: httpx.Client | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.answered_at: datetime | None = None  # by Prometheus, and stored
        self._store = store
        self._url = f"{prometheus_url.rstrip('/')}/api/v1/alerts"
        self._every = every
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
            incident, scope = of_alert(str(uuid.uuid4()), one.alert, asked)
            filed, fresh = self._store.file_alert(incident, scope, one.key, asked)
            if fresh:
                new += 1
                log.info(
                    "incident=%s alert=%s target=%s", filed.incident.incident_id, one.alert.name, one.target
                )
        self._store.resolve_all_but([one.key for one in current], asked)
        self.answered_at = asked
        return new

    def run(self) -> None:
        """Until ``stop``. A failure is not "no alert": nothing is resolved, and /healthz tells how old the
        last answer is."""
        while not self._stop.is_set():
            try:
                self.poll()
            # ValueError: no JSON, or not what Prometheus answers.
            except (httpx.HTTPError, ValueError, DatabaseError, PoolTimeout) as error:
                log.warning("alerts not read: %s", type(error).__name__)
            self._stop.wait(self._every)

    def stop(self) -> None:
        self._stop.set()
