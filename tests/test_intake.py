"""Complaints and alerts on their way in. What needs PostgreSQL is marked: python -m lab db, pytest -m db."""

import itertools
import os
import random
import subprocess
import sys
import threading
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from pydantic import ValidationError

from lab.config import AGENT_DB, ROOT
from rootcause import cli
from rootcause.alerts import AlertWatch, firing
from rootcause.api import MAX_BODY, Principals, build, hashed, load_principals
from rootcause.contracts.incident import IncidentRequest
from rootcause.incidents import Refused, of_alert, of_complaint
from rootcause.store import Store

NOW = datetime(2026, 12, 25, 9, 0, 3, tzinfo=UTC)
FANOUT, LIKES = "streamhub-feed-fanout", "streamhub-like-write-behind"
WHO = Principals.model_validate(
    {
        "principal": [
            {"name": "oncall", "token_sha256": hashed("t-oncall"), "viewers": "*"},
            {"name": "ann", "token_sha256": hashed("t-ann"), "viewers": ["101"]},
            {"name": "bob", "token_sha256": hashed("t-bob"), "viewers": ["102"]},
        ]
    }
)


def complaint(**changes: Any) -> dict[str, Any]:
    return {
        "entry": "complaint",
        "symptom": "feed_missing",
        "observed_at": NOW.isoformat(),
        "subject": {"viewer_id": "101", "author_id": "202", "video_id": "303"},
    } | changes


def reported(name: str, since: datetime, state: str = "firing", **labels: str) -> dict[str, Any]:
    at = since.strftime("%Y-%m-%dT%H:%M:%S.123456789Z")  # Prometheus gives nanoseconds
    return {"labels": {"alertname": name, **labels}, "state": state, "activeAt": at, "value": "1e+02"}


def answer(*alerts: dict[str, Any]) -> dict[str, Any]:
    return {"status": "success", "data": {"alerts": list(alerts)}}


# ---- without a database ----


def test_an_incident_sees_the_objects_of_its_complaint_and_the_time_before_it() -> None:
    request = IncidentRequest.model_validate(complaint(observed_at=(NOW - timedelta(minutes=3)).isoformat()))
    incident, scope = of_complaint("i", request, NOW)
    assert (scope.viewer_ids, scope.author_ids, scope.video_ids) == ({"101"}, {"202"}, {"303"})
    assert incident.window.start == NOW - timedelta(minutes=8) == incident.baseline.end
    assert NOW - timedelta(seconds=10) < incident.window.end < NOW


@pytest.mark.parametrize(
    "at",
    [
        (NOW + timedelta(minutes=2)).isoformat(),
        (NOW - timedelta(minutes=56)).isoformat(),
        "0001-01-01T00:00:00Z",
        "9999-12-31T23:59:59Z",
    ],
)
def test_what_is_too_old_or_yet_to_come_is_refused(at: str) -> None:
    request = IncidentRequest.model_validate(complaint(observed_at=at))
    with pytest.raises(Refused, match="observed_at"):
        of_complaint("i", request, NOW)


def test_only_firing_alerts_about_registered_components_count() -> None:
    found = firing(
        answer(
            reported("Lagging", NOW, consumergroup=FANOUT),
            reported("Lagging", NOW, "pending", consumergroup=LIKES),
            reported("Lagging", NOW, consumergroup="someone-else"),
            reported("ServiceDown", NOW, service="streamhub-transcoder"),
            reported("ServiceDown", NOW, service="streamhub-worker", job="streamhub"),
            # Named by both, and one of them is unknown: not a guess at the other.
            reported("Odd", NOW, service="streamhub-worker", consumergroup="someone-else"),
            reported("Watchdog", NOW),
        )
    )
    assert [(one.alert and one.alert.name, one.target, one.pending) for one in found] == [
        ("Lagging", FANOUT, False),
        (None, LIKES, True),
        ("ServiceDown", "streamhub-worker", False),
    ]


def test_an_alert_is_told_apart_by_its_labels() -> None:
    alerts = [
        reported("Lagging", NOW, consumergroup=FANOUT),
        reported("Lagging", NOW, consumergroup=LIKES),
        reported("Empty", NOW, consumergroup=FANOUT),
        reported("Lagging", NOW, consumergroup=FANOUT, severity="critical"),
    ]
    assert len({one.key for one in firing(answer(*alerts))}) == 4
    again = reported("Lagging", NOW + timedelta(minutes=1), consumergroup=FANOUT) | {"value": "7"}
    assert firing(answer(again))[0].key == firing(answer(alerts[0]))[0].key


@pytest.mark.parametrize("value", ["+Inf", "-Inf", "NaN", "", None, "many"])
def test_a_value_that_is_no_number_is_left_out(value: Any) -> None:
    [found] = firing(answer(reported("Ratio", NOW, consumergroup=FANOUT) | {"value": value}))
    assert found.alert is not None and found.alert.value is None


@pytest.mark.parametrize(
    "odd",
    [
        {"activeAt": "soon"},
        {"activeAt": None},
        {"state": "strange"},
        {"labels": {"alertname": " "}},
        {"labels": {"alertname": "a\0b"}},
        {"labels": {}},
    ],
)
def test_an_alert_that_cannot_be_read_is_still_there(odd: dict[str, Any]) -> None:
    good, bad = (reported("Lagging", NOW, consumergroup=group) for group in (FANOUT, LIKES))
    bad |= odd | ({"labels": odd["labels"] | {"consumergroup": LIKES}} if "labels" in odd else {})
    first, second = firing(answer(bad, good))
    assert first.alert is None and first.target == LIKES
    assert second.alert is not None and second.target == FANOUT


@pytest.mark.parametrize("began", ["0001-01-01T00:00:00Z", "9999-12-31T23:59:59Z"])
def test_an_alert_of_any_age_has_a_window(began: str) -> None:
    [found] = firing(answer(reported("Lagging", NOW, consumergroup=FANOUT) | {"activeAt": began}))
    assert found.alert is not None
    incident, _ = of_alert("i", found.alert, NOW)
    assert NOW - timedelta(hours=1) <= incident.window.start < incident.window.end < NOW


@pytest.mark.parametrize("bad", [{}, {"status": "error"}, [], {"status": "success", "data": {}}, None])
def test_an_answer_that_is_none_is_not_an_empty_one(bad: Any) -> None:
    with pytest.raises(ValueError):
        firing(bad)


def test_callers_have_to_be_told_apart(tmp_path: Path) -> None:
    one = WHO.principal[0].model_dump(mode="json")
    for wrong in ([], [one, one | {"name": "other"}], [one, one | {"token_sha256": "0" * 64}]):
        with pytest.raises(ValidationError):
            Principals.model_validate({"principal": wrong})
    with pytest.raises(ValidationError):  # else its complaints would be taken for alerts
        Principals.model_validate({"principal": [one | {"name": "prometheus"}]})
    file = tmp_path / "who.toml"
    file.write_text('[[principal]]\nname = "x"\ntoken_sha256 = "secret-by-mistake"\n')
    with pytest.raises(Refused) as caught:
        load_principals(file)
    assert "secret-by-mistake" not in str(caught.value)


def test_a_new_token_fits_into_the_list(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["token", "oncall"]) == 0
    first, _, rest = capsys.readouterr().out.partition("\n")
    token = first.rpartition(" ")[2]
    file = tmp_path / "who.toml"
    file.write_text(rest)
    assert load_principals(file).by_token()[hashed(token)].on_call and token not in rest


def test_serve_names_what_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in list(os.environ):
        if name.startswith("ROOTCAUSE_"):
            monkeypatch.delenv(name)
    assert cli.main(["serve"]) == 1
    assert "ROOTCAUSE_DATABASE_URL, ROOTCAUSE_PRINCIPALS" in capsys.readouterr().err
    who = tmp_path / "who.toml"
    who.write_text(f'[[principal]]\nname = "x"\ntoken_sha256 = "{hashed("t")}"\nviewers = "*"\n')
    monkeypatch.setenv("ROOTCAUSE_PRINCIPALS", str(who))
    monkeypatch.setenv("ROOTCAUSE_DATABASE_URL", "rootcause:hunter2@127.0.0.1:1/x")
    assert cli.main(["serve"]) == 1
    error = capsys.readouterr().err
    assert "ROOTCAUSE_DATABASE_URL" in error and "hunter2" not in error
    monkeypatch.setenv("ROOTCAUSE_PROMETHEUS_URL", "http://localhost:abc")
    assert cli.main(["serve"]) == 1
    assert "ROOTCAUSE_PROMETHEUS_URL" in capsys.readouterr().err


def test_the_service_never_loads_what_opens_streamhub() -> None:
    code = (
        "import sys, rootcause.cli, rootcause.api, rootcause.alerts, rootcause.store;"
        "never = ('rootcause.tools.live', 'pymysql', 'redis', 'confluent_kafka');"
        "print([name for name in never if name in sys.modules])"
    )
    run = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert run.stdout.strip() == "[]"


# ---- with one ----

db = pytest.mark.db
type Call = Callable[..., httpx.Response]


@contextmanager
def new_database() -> Iterator[str]:
    """One of its own, next to the one that somebody may be using."""
    server = os.environ.get("ROOTCAUSE_TEST_DATABASE", AGENT_DB)
    name = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(server, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            yield server.rpartition("/")[0] + "/" + name
        finally:
            connection.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture(scope="module")
def database() -> Iterator[str]:
    with new_database() as url:
        yield url


@pytest.fixture
def store(database: str) -> Iterator[Store]:
    found = Store(database)
    found.prepare()
    with psycopg.connect(database, autocommit=True) as connection:
        connection.execute("TRUNCATE incident, incident_link")
    yield found
    found.close()


class Clock:
    def __init__(self) -> None:
        self.at = NOW

    def __call__(self) -> datetime:
        return self.at


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(store: Store, clock: Clock) -> Iterator[TestClient]:
    with TestClient(build(store, WHO, now=clock)) as found:
        yield found


def headers(who: str, key: str | None = None) -> dict[str, str]:
    return {"Authorization": f"Bearer t-{who}"} | ({"Idempotency-Key": key} if key else {})


def file(client: TestClient, who: str = "oncall", key: str | None = None, **changes: Any) -> httpx.Response:
    return client.post("/incidents", json=complaint(**changes), headers=headers(who, key))


def count(store: Store) -> int:
    return len(store.latest(100))


@db
def test_a_complaint_becomes_an_incident(client: TestClient) -> None:
    reply = file(client)
    assert reply.status_code == 201 and not reply.json()["duplicate"]
    shown = client.get(f"/incidents/{reply.json()['incident_id']}", headers=headers("oncall")).json()
    filed = shown["filed"]
    assert filed["status"] == "RECEIVED" and filed["reported_by"] == "oncall" and shown["links"] == []
    assert filed["incident"]["subject"]["video_id"] == "303"  # ids stay text
    assert filed["scope"]["video_ids"] == ["303"]
    assert filed["received_at"] == "2026-12-25T09:00:03Z"


@db
def test_the_same_request_twice_is_one_incident(client: TestClient, clock: Clock, store: Store) -> None:
    first = file(client, key="k-1")
    clock.at += timedelta(hours=3)  # by now it would be too old for a new one
    second = file(client, key="k-1")
    assert (first.status_code, second.status_code) == (201, 200)
    assert second.json() == first.json() | {"duplicate": True}
    assert count(store) == 1


@db
def test_a_key_stands_for_one_request_of_one_caller(client: TestClient, store: Store) -> None:
    file(client, "ann", "k-1")
    other = file(client, "ann", "k-1", question="and now?")
    assert other.status_code == 409 and "incident_id" not in other.json()
    mine = file(client, "oncall", "k-1")
    assert mine.status_code == 201 and count(store) == 2


@db
def test_without_a_key_nothing_is_taken_for_the_same(client: TestClient, store: Store) -> None:
    ids = {file(client).json()["incident_id"] for _ in range(2)}
    assert len(ids) == count(store) == 2


@db
def test_the_same_request_many_times_at_once_is_one_incident(client: TestClient, store: Store) -> None:
    with ThreadPoolExecutor(12) as pool:
        replies = list(pool.map(lambda _: file(client, key="k-1"), range(24)))
    assert sorted(reply.status_code for reply in replies) == [200] * 23 + [201]
    assert len({reply.json()["incident_id"] for reply in replies}) == count(store) == 1


@db
def test_nobody_gets_in_without_a_token(client: TestClient, store: Store) -> None:
    for sent in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": "Basic t-oncall"}):
        for method, path in (
            ("POST", "/incidents"),
            ("GET", "/incidents"),
            ("GET", f"/incidents/{uuid.uuid4()}"),
            ("POST", f"/incidents/{uuid.uuid4()}/links"),
            ("POST", f"/incidents/{uuid.uuid4()}/links/{uuid.uuid4()}/split"),
        ):
            assert client.request(method, path, headers=sent, content=b"{").status_code == 401
    assert count(store) == 0


@db
def test_a_caller_reports_and_sees_only_what_is_granted(client: TestClient, store: Store) -> None:
    refused = file(client, "bob")  # for viewer 101
    assert refused.status_code == 403 and "101" not in refused.text
    unnamed = file(client, "bob", symptom="like_gap", subject={"video_id": "303"})
    assert unnamed.status_code == 403 and count(store) == 0

    ann = file(client, "ann").json()["incident_id"]
    path = f"/incidents/{ann}"
    assert client.get(path, headers=headers("ann")).status_code == 200
    hidden, absent = (
        client.get(where, headers=headers("bob")) for where in (path, f"/incidents/{uuid.uuid4()}")
    )
    assert hidden.status_code == absent.status_code == 404 and hidden.json() == absent.json()
    assert client.get("/incidents", headers=headers("bob")).json() == []
    assert len(client.get("/incidents", headers=headers("ann")).json()) == 1
    other = file(client, "ann").json()["incident_id"]
    body = {"incident_id": other, "reason": "secret"}
    assert client.post(f"{path}/links", json=body, headers=headers("ann")).status_code == 403
    assert client.post(f"{path}/links", json=body, headers=headers("oncall")).status_code == 201
    assert client.get(path, headers=headers("ann")).json()["links"] == []
    split = client.post(f"{path}/links/{other}/split", json={"reason": "x"}, headers=headers("ann"))
    assert split.status_code == 403
    assert len(client.get(path, headers=headers("oncall")).json()["links"]) == 1


@db
def test_a_request_id_opens_nothing_for_an_ordinary_caller(client: TestClient) -> None:
    subject = complaint()["subject"] | {"request_id": "someone-elses"}
    for who, granted in (("ann", []), ("oncall", ["someone-elses"])):
        made = file(client, who, subject=subject).json()["incident_id"]
        filed = client.get(f"/incidents/{made}", headers=headers("oncall")).json()["filed"]
        assert filed["scope"]["request_ids"] == granted
        assert filed["incident"]["subject"]["request_id"] == "someone-elses"


@db
def test_what_is_missing_is_named(client: TestClient, store: Store) -> None:
    reply = file(client, subject={"video_id": "303"})
    assert reply.status_code == 422 and reply.json()["missing"] == ["subject.viewer_id", "subject.author_id"]
    assert count(store) == 0


@db
@pytest.mark.parametrize(
    ("changes", "status"),
    [
        ({"entry": "alert", "symptom": "component_alert"}, 422),  # those come from Prometheus only
        ({"entry": "alert"}, 422),
        ({"entry": "regression", "symptom": "regression"}, 422),
        ({"symptom": "detail_slow"}, 422),
        ({"subject": {"viewer_id": "1 OR 1=1", "author_id": "202", "video_id": "303"}}, 422),
        ({"subject": {"viewer_id": 101, "author_id": "202", "video_id": "303"}}, 422),
        ({"scope": {"viewer_ids": ["DROP"]}}, 422),
        ({"question": "a\u0000DROP"}, 422),
        ({"question": "DROP" * MAX_BODY}, 413),
        ({"observed_at": "2026-12-25T09:00:03"}, 422),
        ({"observed_at": "2026-12-25T07:00:03Z"}, 422),
        ({"observed_at": "0001-01-01T00:00:00Z"}, 422),
    ],
)
def test_a_bad_request_is_refused_and_not_repeated(
    client: TestClient, store: Store, changes: dict[str, Any], status: int
) -> None:
    reply = file(client, **changes)
    assert reply.status_code == status and count(store) == 0
    assert "OR 1=1" not in reply.text and "DROP" not in reply.text and "2026" not in reply.text


@db
def test_other_nonsense_is_refused_too(client: TestClient, store: Store) -> None:
    for content in (b"", b"[]", b"null", b"{", b"\xff", b"[" * 5000):
        reply = client.post("/incidents", content=content, headers=headers("oncall"))
        assert reply.status_code == 422, content[:10]
    assert file(client, key="k 1").status_code == file(client, key="k" * 201).status_code == 422
    assert file(client, question=r"the text \u0000 is harmless").status_code == 201
    assert client.get("/openapi.json").status_code == 404
    for path in ("/incidents/DROP", "/incidents?limit=DROP", "/incidents/%00"):
        reply = client.get(path, headers=headers("oncall"))
        assert reply.status_code == 422 and "DROP" not in reply.text
    assert count(store) == 1


@db
def test_incidents_are_put_together_and_taken_apart_by_people(client: TestClient) -> None:
    one, two, three = (file(client).json()["incident_id"] for _ in range(3))
    who = headers("oncall")

    def links(incident: str) -> list[dict[str, Any]]:
        return client.get(f"/incidents/{incident}", headers=who).json()["links"]

    assert links(one) == []  # at the same moment, and still nobody has said that they belong together
    body = {"incident_id": two, "reason": "same worker"}
    assert client.post(f"/incidents/{one}/links", json=body, headers=who).status_code == 201
    back = {"incident_id": one, "reason": "again"}
    assert client.post(f"/incidents/{two}/links", json=back, headers=who).status_code == 200
    [link], [reverse] = links(one), links(two)
    assert link["incident_id"] == two and reverse["incident_id"] == one
    assert link["reason"] == "same worker" and link["linked_by"] == "oncall" and link["split_at"] is None
    assert links(three) == []

    apart = f"/incidents/{two}/links/{one}/split"
    assert client.post(apart, json={"reason": "two causes"}, headers=who).status_code == 200
    assert client.post(apart, json={"reason": "two causes"}, headers=who).status_code == 404
    [ended] = links(one)
    assert ended["split_reason"] == "two causes" and ended["split_by"] == "oncall" and ended["split_at"]
    assert client.post(f"/incidents/{one}/links", json=body, headers=who).status_code == 201
    assert [entry["split_at"] is None for entry in links(one)] == [False, True]


@db
def test_a_link_needs_two_incidents_and_a_reason(client: TestClient) -> None:
    one = file(client).json()["incident_id"]
    for body, status in (
        ({"incident_id": one, "reason": "itself"}, 422),
        ({"incident_id": str(uuid.uuid4()), "reason": "x"}, 404),
        ({"incident_id": str(uuid.uuid4()), "reason": " "}, 422),
        ({"incident_id": str(uuid.uuid4())}, 422),
    ):
        reply = client.post(f"/incidents/{one}/links", json=body, headers=headers("oncall"))
        assert reply.status_code == status


# ---- alerts ----


class Prometheus:
    """Answers with what is set, or fails."""

    def __init__(self) -> None:
        self.alerts: list[dict[str, Any]] = []
        self.broken: str | None = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/alerts"
        if self.broken == "down":
            raise httpx.ConnectError("no")
        if self.broken == "bug":
            raise RuntimeError
        if self.broken == "500":
            return httpx.Response(500, json=answer())
        if self.broken:
            return httpx.Response(200, text=self.broken)
        return httpx.Response(200, json=answer(*self.alerts))


@pytest.fixture
def prometheus() -> Prometheus:
    return Prometheus()


@pytest.fixture
def watch(store: Store, prometheus: Prometheus, clock: Clock) -> AlertWatch:
    http = httpx.Client(transport=httpx.MockTransport(prometheus))
    return AlertWatch(store, "http://prometheus/", 0.01, http=http, now=clock)


@db
def test_one_firing_is_one_incident(
    watch: AlertWatch, prometheus: Prometheus, clock: Clock, store: Store
) -> None:
    began = NOW - timedelta(seconds=40)
    prometheus.alerts = [reported("Lagging", began, consumergroup=FANOUT)]
    assert watch.poll() == 1
    clock.at += timedelta(seconds=15)
    assert watch.poll() == 0
    [filed] = store.latest(10)
    assert filed.seen == 2 and filed.last_seen_at == clock.at and filed.quiet_since is None
    incident = filed.incident
    assert incident.entry == "alert" and incident.symptom == "component_alert"
    assert incident.window.start == incident.alerts[0].starts_at - timedelta(minutes=1)
    # Nobody has said whom it concerns.
    assert incident.subject.model_dump(exclude_none=True) == {}
    assert not (filed.scope.viewer_ids or filed.scope.author_ids or filed.scope.video_ids)

    prometheus.alerts, seen = [], clock.at
    for _ in range(5):
        clock.at += timedelta(minutes=1)
        watch.poll()
        assert store.latest(10)[0].quiet_since is None
    clock.at += timedelta(minutes=1)
    watch.poll()
    assert store.latest(10)[0].quiet_since == seen

    # The next firing of the same alert is another incident.
    prometheus.alerts = [reported("Lagging", clock.at, consumergroup=FANOUT)]
    clock.at += timedelta(seconds=30)
    assert watch.poll() == 1
    assert [one.quiet_since is None for one in store.latest(10)] == [True, False]


@db
def test_alerts_at_the_same_time_stay_apart(watch: AlertWatch, prometheus: Prometheus, store: Store) -> None:
    prometheus.alerts = [
        reported("Empty", NOW, consumergroup=FANOUT),
        reported("Empty", NOW, consumergroup=LIKES),
        reported("ServiceDown", NOW, service="streamhub-worker"),
    ]
    assert watch.poll() == 3
    assert all(store.links(one.incident.incident_id) == [] for one in store.latest(10))


@db
@pytest.mark.parametrize("broken", ["down", "500", "<html>", '{"status": "error"}', "bug"])
def test_no_answer_does_not_end_an_alert(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock, broken: str
) -> None:
    prometheus.alerts = [reported("Lagging", NOW, consumergroup=FANOUT)]
    watch.poll()
    prometheus.broken = broken
    clock.at += timedelta(hours=5)
    thread = threading.Thread(target=watch.run, daemon=True)
    thread.start()
    try:
        thread.join(0.2)
        assert thread.is_alive()  # it goes on asking
        assert store.latest(10)[0].quiet_since is None and watch.answered_at == NOW
        # Without the alert, and still it only counts from here.
        prometheus.alerts, prometheus.broken = [], None
        for minute in range(6):
            assert minute == 5 or store.latest(10)[0].quiet_since is None
            clock.at += timedelta(minutes=1)
            for _ in range(200):
                if watch.answered_at == clock.at:
                    break
                thread.join(0.01)
            assert watch.answered_at == clock.at
        thread.join(0.1)
    finally:
        watch.stop()
        thread.join(5)
    assert store.latest(10)[0].quiet_since == NOW and not thread.is_alive()


@db
def test_a_restart_of_prometheus_is_not_a_new_firing(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock
) -> None:
    """It forgets since when the rule has been true: pending first, then firing with another start."""
    prometheus.alerts = [reported("Lagging", NOW, consumergroup=FANOUT)]
    watch.poll()
    for alerts in (
        [],
        [reported("Lagging", NOW + timedelta(seconds=20), "pending", consumergroup=FANOUT)],
        [reported("Lagging", NOW + timedelta(seconds=20), consumergroup=FANOUT)],
    ):
        clock.at += timedelta(seconds=15)
        prometheus.alerts = alerts
        watch.poll()
    [filed] = store.latest(10)
    assert filed.quiet_since is None and filed.seen == 2
    assert filed.incident.alerts[0].starts_at.replace(microsecond=0) == NOW  # as it was first told
    # And the time that it was away is forgotten.
    prometheus.alerts = []
    clock.at += timedelta(minutes=5)
    watch.poll()
    assert store.latest(10)[0].quiet_since is None


def outage(prometheus: Prometheus, watch: AlertWatch) -> None:
    prometheus.broken = "down"
    with pytest.raises(httpx.ConnectError):
        watch.poll()
    prometheus.broken = None


@db
def test_time_without_an_answer_does_not_count(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock
) -> None:
    alert = reported("Lagging", NOW, consumergroup=FANOUT)
    for alerts, open_after in (([], True), ([alert], True), ([], True)):
        prometheus.alerts = [alert]
        watch.poll()
        prometheus.alerts = []
        clock.at += timedelta(minutes=1)
        watch.poll()  # missing once
        outage(prometheus, watch)
        clock.at += timedelta(minutes=10)
        prometheus.alerts = alerts
        assert watch.poll() == 0
        [filed] = store.latest(10)
        assert (filed.quiet_since is None) == open_after
    # From the last outage on, it is missing for five minutes.
    for minute in range(1, 6):
        clock.at += timedelta(minutes=1)
        watch.poll()
        assert (store.latest(10)[0].quiet_since is None) == (minute < 5)


@db
def test_who_asks_seldom_needs_more_than_one_answer_without_it(
    store: Store, prometheus: Prometheus, clock: Clock
) -> None:
    http = httpx.Client(transport=httpx.MockTransport(prometheus))
    watch = AlertWatch(store, "http://p", 300, http=http, now=clock)
    alert = reported("Lagging", NOW, consumergroup=FANOUT)
    for alerts, still in (([alert], True), ([], True), ([alert], True), ([], True), ([], False)):
        prometheus.alerts = alerts
        watch.poll()
        [filed] = store.latest(10)
        assert (filed.quiet_since is None) == still
        clock.at += timedelta(minutes=5)


@db
def test_pending_after_a_restart_is_not_away(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock
) -> None:
    for state, minutes in (("firing", 1), ("pending", 12), ("firing", 1)):  # with a long "for"
        for _ in range(minutes):
            clock.at += timedelta(minutes=1)
            prometheus.alerts = [reported("Lagging", NOW, state, consumergroup=FANOUT)]
            watch.poll()
    [filed] = store.latest(10)
    assert filed.quiet_since is None and filed.seen == 2


@db
@pytest.mark.parametrize("ahead", [timedelta(hours=2), timedelta(days=365 * 5000)])
def test_a_start_yet_to_come_is_one_firing(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock, ahead: timedelta
) -> None:
    prometheus.alerts = [reported("Lagging", NOW + ahead, consumergroup=FANOUT)]
    assert [watch.poll() for _ in range(4)] == [1, 0, 0, 0]


@db
def test_nobody_asked_for_hours(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock
) -> None:
    prometheus.alerts = [reported("Lagging", NOW, consumergroup=FANOUT)]
    watch.poll()
    clock.at += timedelta(hours=8)
    assert watch.poll() == 0  # it has been firing all along
    prometheus.alerts = [reported("Lagging", clock.at + timedelta(hours=4), consumergroup=FANOUT)]
    clock.at += timedelta(hours=5)
    assert watch.poll() == 1  # it began in between


@db
def test_an_odd_alert_hides_no_other_and_is_not_over(
    watch: AlertWatch, prometheus: Prometheus, store: Store, clock: Clock
) -> None:
    good, odd = (reported("Lagging", NOW, consumergroup=group) for group in (FANOUT, LIKES))
    prometheus.alerts = [odd]
    watch.poll()
    prometheus.alerts = []
    clock.at += timedelta(minutes=1)
    watch.poll()  # missing once, and then odd
    prometheus.alerts = [odd | {"activeAt": "soon"}, good]
    assert watch.poll() == 1
    for _ in range(12):
        clock.at += timedelta(minutes=1)
        watch.poll()
    assert [one.quiet_since for one in store.latest(10)] == [None, None]


@db
def test_a_late_answer_does_not_take_away_what_was_seen_since(store: Store) -> None:
    [one] = firing(answer(reported("Lagging", NOW, consumergroup=FANOUT)))
    assert one.alert is not None
    store.file_alert(*of_alert("i", one.alert, NOW), one.key, NOW)
    minutes = [timedelta(minutes=minute) for minute in range(6)]
    store.answered([], NOW - timedelta(seconds=1), minutes[5], minutes[2])  # asked before that
    for minute in minutes[1:]:
        store.answered([], NOW + minute, minutes[5], minutes[2])
    assert store.latest(10)[0].quiet_since is None


@db
def test_many_who_ask_at_once_file_an_alert_once(store: Store, prometheus: Prometheus, clock: Clock) -> None:
    prometheus.alerts = [reported("Lagging", NOW, consumergroup=group) for group in (FANOUT, LIKES)]
    watches = [
        AlertWatch(
            store, "http://p", 1, http=httpx.Client(transport=httpx.MockTransport(prometheus)), now=clock
        )
        for _ in range(6)
    ]
    with ThreadPoolExecutor(6) as pool:
        new = list(pool.map(lambda watch: watch.poll(), watches))
    assert sum(new) == count(store) == 2


@db
def test_those_who_know_of_different_alerts_do_not_block_each_other(store: Store) -> None:
    alerts = [reported("Lagging", NOW, consumergroup=FANOUT, shard=str(number)) for number in range(40)]
    moments = itertools.count(1)  # each asks later than the one before
    known = firing(answer(*alerts))
    for one in known:
        assert one.alert is not None
        store.file_alert(*of_alert(str(uuid.uuid4()), one.alert, NOW), one.key, NOW)

    def ask(who: int) -> None:
        choice = random.Random(who)
        for _ in range(40):
            present = [one.key for one in known if choice.random() < 0.5]
            store.answered(
                present, NOW + timedelta(seconds=next(moments)), timedelta(hours=1), timedelta(minutes=2)
            )

    with ThreadPoolExecutor(6) as pool:
        list(pool.map(ask, range(6)))  # a deadlock would be raised here


# ---- as a service ----


@db
def test_health_tells_how_old_the_alerts_are(store: Store, watch: AlertWatch, prometheus: Prometheus) -> None:
    with TestClient(build(store, WHO, watch)) as client:
        for _ in range(200):
            if (seen := client.get("/healthz").json()["alerts_read_at"]) is not None:
                break
        assert seen == "2026-12-25T09:00:03Z" and client.get("/healthz").json()["asks_for_alerts"]
    with TestClient(build(store, WHO)) as client:
        assert client.get("/healthz").json() == {"asks_for_alerts": False, "alerts_read_at": None}


@db
def test_without_the_database_nothing_is_accepted(database: str, clock: Clock) -> None:
    gone = Store(database, timeout=0.2)
    gone.prepare()
    gone.close()
    with TestClient(build(gone, WHO, now=clock)) as client:
        assert client.get("/healthz").status_code == 503
        reply = file(client)
    assert reply.status_code == 503 and "postgres" not in reply.text


@db
def test_the_schema_can_be_prepared_by_many_at_once() -> None:
    with new_database() as url:  # an empty one: only the first time is a race
        stores = [Store(url) for _ in range(8)]
        try:
            with ThreadPoolExecutor(8) as pool:
                list(pool.map(lambda one: one.prepare(), stores))
        finally:
            for one in stores:
                one.close()


def test_the_rules_of_the_lab_keep_the_labels_that_name_a_component() -> None:
    text = (ROOT / "lab" / "infra" / "alerts.yml").read_text(encoding="utf-8")
    assert text.count("- alert:") == 3 and text.count("by (consumergroup)") == 2
    assert "expr: up{" in text  # with the service label of prometheus.yml
