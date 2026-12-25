"""The agent's own database: which incidents there are, and which of them somebody put together.

What must not exist twice is unique in the schema, so several processes can take in incidents at once.
"""

from collections.abc import Iterable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

from rootcause.contracts.base import ContractModel, Text, UtcDatetime
from rootcause.contracts.incident import Incident, Scope
from rootcause.incidents import LONGEST

SCHEMA = Path(__file__).with_name("schema.sql")
_SCHEMA_LOCK, _ALERTS_LOCK = 0x526F6F7443, 0x526F6F7444  # any numbers, as long as all take the same


class Filed(ContractModel):
    incident: Incident
    scope: Scope
    status: Literal["RECEIVED"]
    reported_by: Text
    received_at: UtcDatetime
    last_seen_at: UtcDatetime
    seen: int
    # Of an alert: when it was last seen, once Prometheus has gone on without it. No proof that it is over.
    quiet_since: UtcDatetime | None


class Link(ContractModel):
    incident_id: Text  # of the other one
    reason: Text
    linked_by: Text
    linked_at: UtcDatetime
    split_reason: Text | None
    split_by: Text | None
    split_at: UtcDatetime | None


class KeyReusedError(Exception):
    """The same request key came with another request."""


_FILED = "incident, scope, status, reported_by, received_at, last_seen_at, seen, quiet_since"


class Store:
    def __init__(self, url: str, timeout: float = 5) -> None:
        options = {"row_factory": dict_row, "connect_timeout": max(2, int(timeout))}
        self._pool = ConnectionPool(url, min_size=1, max_size=8, timeout=timeout, kwargs=options, open=True)

    def close(self) -> None:
        self._pool.close()

    def prepare(self) -> None:
        with self._pool.connection() as connection:
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (_SCHEMA_LOCK,))
            connection.execute(SCHEMA.read_text(encoding="utf-8"))

    def answers(self) -> None:
        with self._pool.connection() as connection:
            connection.execute("SELECT 1 FROM incident LIMIT 1")

    # ---- incidents ----

    def by_request(self, reported_by: str, key: str, sha256: str) -> Filed | None:
        with self._pool.connection() as connection:
            row = connection.execute(
                f"SELECT {_FILED}, request_sha256 FROM incident WHERE reported_by = %s AND request_key = %s",
                (reported_by, key),
            ).fetchone()
        if row is None:
            return None
        if row.pop("request_sha256") != sha256:
            raise KeyReusedError
        return Filed.model_validate(row)

    def file_complaint(
        self,
        incident: Incident,
        scope: Scope,
        reported_by: str,
        now: datetime,
        key: str | None = None,
        sha256: str | None = None,
    ) -> tuple[Filed, bool]:
        """The incident, and whether it is new. Of the same request sent twice, the first one counts."""
        with self._pool.connection() as connection:
            row = connection.execute(
                "INSERT INTO incident (incident_id, reported_by, request_key, request_sha256, incident,"
                " scope, received_at, last_seen_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                f" ON CONFLICT (reported_by, request_key) DO NOTHING RETURNING {_FILED}",
                (incident.incident_id, reported_by, key, sha256, _json(incident), _json(scope), now, now),
            ).fetchone()
        if row:
            return Filed.model_validate(row), True
        assert key is not None and sha256 is not None  # without a key there is nothing to collide with
        known = self.by_request(reported_by, key, sha256)
        assert known is not None
        return known, False

    def file_alert(self, incident: Incident, scope: Scope, key: str, now: datetime) -> tuple[Filed, bool]:
        """The incident of this firing, and whether it is new. ``answered`` ends a firing."""
        began = min(incident.alerts[0].starts_at, now)  # the clock of Prometheus may be ahead
        with self._pool.connection() as connection:
            # Nobody may have asked for days. What began long after the last look is another one.
            connection.execute(
                "UPDATE incident SET quiet_since = last_seen_at"
                " WHERE alert_key = %s AND quiet_since IS NULL AND last_seen_at + %s < %s",
                (key, LONGEST, began),
            )
            row = connection.execute(
                "INSERT INTO incident (incident_id, reported_by, alert_key, incident, scope, received_at,"
                " last_seen_at) VALUES (%s, 'prometheus', %s, %s, %s, %s, %s)"
                " ON CONFLICT (alert_key) WHERE quiet_since IS NULL DO UPDATE"
                " SET seen = incident.seen + 1,"
                " last_seen_at = greatest(incident.last_seen_at, excluded.last_seen_at)"
                f" RETURNING {', '.join(f'incident.{name.strip()}' for name in _FILED.split(','))}",
                (incident.incident_id, key, _json(incident), _json(scope), now, now),
            ).fetchone()
        assert row is not None
        filed = Filed.model_validate(row)
        return filed, filed.incident.incident_id == incident.incident_id

    def answered(self, present: Iterable[str], asked: datetime, quiet: timedelta, gap: timedelta) -> None:
        """Prometheus was asked then and knew just these. What stays away for ``quiet`` is closed.

        Only time with answers counts: after more than ``gap`` without one it starts again."""
        open_alert = "alert_key IS NOT NULL AND quiet_since IS NULL"
        with self._pool.connection() as connection:
            # One at a time: two that know of different alerts would wait for each other's rows.
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (_ALERTS_LOCK,))
            connection.execute(
                "UPDATE incident SET missing_since = NULL, missing_until = NULL,"
                f" last_seen_at = greatest(last_seen_at, %s) WHERE {open_alert} AND alert_key = ANY(%s)",
                (asked, list(present)),
            )
            connection.execute(
                "UPDATE incident SET missing_until = greatest(missing_until, %(asked)s), missing_since ="
                " CASE WHEN missing_until >= %(asked)s - %(gap)s THEN missing_since ELSE %(asked)s END"
                # Neither those from above nor what another process has seen since.
                f" WHERE {open_alert} AND last_seen_at < %(asked)s",
                {"asked": asked, "gap": gap},
            )
            connection.execute(
                "UPDATE incident SET quiet_since = last_seen_at"
                f" WHERE {open_alert} AND missing_until - missing_since >= %s",
                (quiet,),
            )

    def get(self, incident_id: str) -> Filed | None:
        with self._pool.connection() as connection:
            row = connection.execute(
                f"SELECT {_FILED} FROM incident WHERE incident_id = %s", (incident_id,)
            ).fetchone()
        return Filed.model_validate(row) if row else None

    def latest(self, limit: int, reported_by: str | None = None) -> list[Filed]:
        with self._pool.connection() as connection:
            rows = connection.execute(
                f"SELECT {_FILED} FROM incident WHERE %(by)s::text IS NULL OR reported_by = %(by)s"
                " ORDER BY received_at DESC, incident_id LIMIT %(limit)s",
                {"by": reported_by, "limit": limit},
            ).fetchall()
        return [Filed.model_validate(row) for row in rows]

    # ---- what belongs together ----

    def links(self, incident_id: str) -> list[Link]:
        """Those that were split again, too."""
        with self._pool.connection() as connection:
            rows = connection.execute(
                "SELECT CASE WHEN first_id = %(id)s THEN second_id ELSE first_id END AS incident_id, reason,"
                " linked_by, linked_at, split_reason, split_by, split_at FROM incident_link"
                " WHERE first_id = %(id)s OR second_id = %(id)s ORDER BY link_id",
                {"id": incident_id},
            ).fetchall()
        return [Link.model_validate(row) for row in rows]

    def link(self, one: str, other: str, reason: str, by: str) -> bool:
        """False: they are linked already."""
        with self._pool.connection() as connection:
            return bool(
                connection.execute(
                    "INSERT INTO incident_link (first_id, second_id, reason, linked_by)"
                    " VALUES (least(%(a)s, %(b)s), greatest(%(a)s, %(b)s), %(reason)s, %(by)s)"
                    " ON CONFLICT (first_id, second_id) WHERE split_at IS NULL DO NOTHING",
                    {"a": one, "b": other, "reason": reason, "by": by},
                ).rowcount
            )

    def split(self, one: str, other: str, reason: str, by: str) -> bool:
        """False: they are not linked."""
        with self._pool.connection() as connection:
            return bool(
                connection.execute(
                    "UPDATE incident_link SET split_at = now(), split_by = %(by)s, split_reason = %(reason)s"
                    " WHERE first_id = least(%(a)s, %(b)s) AND second_id = greatest(%(a)s, %(b)s)"
                    " AND split_at IS NULL",
                    {"a": one, "b": other, "reason": reason, "by": by},
                ).rowcount
            )


def _json(model: ContractModel) -> Any:
    return Jsonb(model.model_dump(mode="json"))
