"""Takes in complaints over HTTP and shows what became of them.

Who is calling comes from the token. The ids in a complaint are claims: a caller may only report for the
viewers that are granted to the token, and the incident then sees the objects of this one complaint.
"""

import hashlib
import json
import logging
import re
import threading
import tomllib
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal, NoReturn

from fastapi import Depends, FastAPI, Header, Query, Request
from fastapi import Path as InPath
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from psycopg import Error as DatabaseError
from pydantic import Field, StringConstraints, ValidationError, model_validator

from rootcause.alerts import AlertWatch
from rootcause.contracts.base import ContractModel, EntityId
from rootcause.contracts.incident import REQUIRED_SUBJECT, IncidentRequest
from rootcause.incidents import Refused, of_complaint
from rootcause.store import Filed, KeyReusedError, Link, Store

audit = logging.getLogger("rootcause.audit")

MAX_BODY = 16 * 1024
KEY = re.compile(r"[\x21-\x7e]{1,200}")
Reason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
IncidentId = Annotated[str, StringConstraints(pattern=r"^[0-9a-f-]{36}$")]


class Principal(ContractModel):
    name: Annotated[str, StringConstraints(pattern=r"^[a-z0-9-]{1,40}$")]
    token_sha256: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
    viewers: Literal["*"] | frozenset[EntityId]  # "*": somebody on call, who may see and link everything

    @property
    def on_call(self) -> bool:
        return self.viewers == "*"


class Principals(ContractModel):
    principal: list[Principal] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> "Principals":
        names = {p.name for p in self.principal}
        if len(names) < len(self.principal) or len(self.by_token()) < len(self.principal):
            raise ValueError("names and tokens have to be different")
        if "prometheus" in names:
            raise ValueError("this name is taken by the alerts")
        return self

    def by_token(self) -> dict[str, Principal]:
        return {p.token_sha256: p for p in self.principal}


def hashed(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def load_principals(file: Path) -> Principals:
    try:
        return Principals.model_validate(tomllib.loads(file.read_text(encoding="utf-8")))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError, ValidationError):
        raise Refused(f"{file} is not a valid list of principals") from None


class Accepted(ContractModel):
    incident_id: str
    status: str
    duplicate: bool  # of a request with the same key


class Shown(ContractModel):
    filed: Filed
    links: list[Link]


class LinkRequest(ContractModel):
    incident_id: IncidentId
    reason: Reason


class SplitRequest(ContractModel):
    reason: Reason


class Health(ContractModel):
    asks_for_alerts: bool
    alerts_read_at: datetime | None  # None: not once since the start


class Problem(Exception):
    def __init__(self, status: int, code: str, message: str, **more: Any) -> None:
        self.status = status
        self.content = {"error": code, "message": message, **more}


def _not_found() -> NoReturn:
    raise Problem(404, "not_found", "there is no such incident")


async def _body(request: Request) -> bytes:
    """Read here and not by the framework, which has no limit and repeats what it does not like."""
    body = b""
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise Problem(413, "too_large", f"the body may have {MAX_BODY} bytes")
    return body


def _parse[T: ContractModel](kind: type[T], body: bytes) -> T:
    try:
        parsed = kind.model_validate_json(body)
    except ValidationError as error:
        problems = error.errors(include_url=False, include_input=False, include_context=False)
        known = {*kind.model_fields, *(n for f in ("subject", "context") for n in _fields(kind, f))}
        places = {".".join(str(part) for part in p["loc"] if str(part) in known) or "body" for p in problems}
        raise Problem(422, "invalid", "not a valid request", fields=sorted(places)) from None
    if any("\0" in text for text in _texts(parsed.model_dump())):  # PostgreSQL has no such character
        raise Problem(422, "invalid", "not a valid request", fields=["body"])
    return parsed


def _texts(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for one in value.values():
            yield from _texts(one)


def _fields(kind: type[ContractModel], name: str) -> tuple[str, ...]:
    field = kind.model_fields.get(name)
    return tuple(field.annotation.model_fields) if field and field.annotation else ()


def build(
    store: Store,
    principals: Principals,
    watch: AlertWatch | None = None,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> FastAPI:
    by_token = principals.by_token()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        thread = threading.Thread(target=watch.run, name="alerts", daemon=True) if watch else None
        if thread:
            thread.start()
        yield
        if watch and thread:
            watch.stop()
            thread.join(timeout=10)

    app = FastAPI(title="RootCause Agent", openapi_url=None, lifespan=lifespan)

    def caller(authorization: Annotated[str | None, Header()] = None) -> Principal:
        scheme, _, token = (authorization or "").partition(" ")
        known = by_token.get(hashed(token)) if scheme.lower() == "bearer" else None
        if known is None:
            raise Problem(401, "unauthorized", "a valid token is needed")
        return known

    Caller = Annotated[Principal, Depends(caller)]

    def on_call(who: Caller) -> Principal:
        if not who.on_call:
            raise Problem(403, "forbidden", "only for somebody on call")
        return who

    OnCall = Annotated[Principal, Depends(on_call)]

    # The body is only read of somebody who is known.
    async def body(request: Request, _: Caller) -> bytes:
        return await _body(request)

    Body = Annotated[bytes, Depends(body)]
    Id = Annotated[IncidentId, InPath()]

    def visible(who: Principal, incident_id: str) -> Filed:
        filed = store.get(incident_id)
        if filed is None or not (who.on_call or filed.reported_by == who.name):
            _not_found()  # the same answer, so that nobody learns which ids exist
        return filed

    @app.exception_handler(Problem)
    async def problem(_: Request, error: Problem) -> JSONResponse:
        headers = {"WWW-Authenticate": "Bearer"} if error.status == 401 else None
        return JSONResponse(error.content, error.status, headers)

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError) -> JSONResponse:
        places = sorted({str(p["loc"][-1]) for p in error.errors() if p["loc"]})
        content = {"error": "invalid", "message": "not a valid request", "fields": places}
        return JSONResponse(content, 422)

    async def no_database(_: Request, error: Exception) -> JSONResponse:
        logging.getLogger(__name__).error("database: %s", type(error).__name__)
        return JSONResponse({"error": "unavailable", "message": "the database does not answer"}, 503)

    app.add_exception_handler(DatabaseError, no_database)

    @app.get("/healthz")
    def health() -> Health:
        store.answers()
        return Health(asks_for_alerts=watch is not None, alerts_read_at=watch and watch.answered_at)

    @app.post("/incidents", status_code=201)
    def report(
        who: Caller, body: Body, idempotency_key: Annotated[str | None, Header()] = None
    ) -> JSONResponse:
        request = _parse(IncidentRequest, body)
        if idempotency_key is not None and not KEY.fullmatch(idempotency_key):
            raise Problem(422, "invalid", "not a valid request", fields=["idempotency-key"])
        if request.entry != "complaint" or request.symptom not in REQUIRED_SUBJECT:
            raise Problem(422, "unsupported", f"only complaints about {', '.join(REQUIRED_SUBJECT)}")
        if missing := request.missing_fields():
            raise Problem(422, "incomplete", "more is needed to trace this", missing=missing)
        if not who.on_call and request.subject.viewer_id not in who.viewers:
            audit.warning("caller=%s refused: viewer is not granted", who.name)
            raise Problem(403, "forbidden", "this token may not report for that viewer")

        sha256 = None
        if idempotency_key is not None:
            canonical = json.dumps(request.model_dump(mode="json"), sort_keys=True)
            sha256 = hashed(canonical)
        try:
            # Looked up first: a request that is sent again much later is still the same one.
            known = store.by_request(who.name, idempotency_key, sha256) if sha256 else None
            fresh = known is None
            if known is None:
                at = now()
                incident, scope = of_complaint(str(uuid.uuid4()), request, at)
                if not who.on_call:  # nothing shows that it was a request of this viewer
                    scope = scope.model_copy(update={"request_ids": frozenset()})
                known, fresh = store.file_complaint(incident, scope, who.name, at, idempotency_key, sha256)
        except KeyReusedError:
            raise Problem(409, "key_reused", "this Idempotency-Key came with another request") from None
        except Refused as error:
            raise Problem(422, "refused", str(error)) from None
        audit.info("caller=%s incident=%s new=%s", who.name, known.incident.incident_id, fresh)
        accepted = Accepted(incident_id=known.incident.incident_id, status=known.status, duplicate=not fresh)
        return JSONResponse(accepted.model_dump(mode="json"), 201 if fresh else 200)

    @app.get("/incidents")
    def latest(who: Caller, limit: Annotated[int, Query(ge=1, le=100)] = 20) -> list[Filed]:
        return store.latest(limit, None if who.on_call else who.name)

    @app.get("/incidents/{incident_id}")
    def show(who: Caller, incident_id: Id) -> Shown:
        filed = visible(who, incident_id)
        # Links name incidents of others.
        return Shown(filed=filed, links=store.links(incident_id) if who.on_call else [])

    @app.post("/incidents/{incident_id}/links", status_code=201)
    def link(who: OnCall, incident_id: Id, body: Body) -> JSONResponse:
        wanted = _parse(LinkRequest, body)
        if wanted.incident_id == incident_id:
            raise Problem(422, "invalid", "an incident is not linked to itself", fields=["incident_id"])
        for one in (incident_id, wanted.incident_id):
            visible(who, one)
        new = store.link(incident_id, wanted.incident_id, wanted.reason, who.name)
        audit.info("caller=%s link=%s,%s new=%s", who.name, incident_id, wanted.incident_id, new)
        return JSONResponse({"linked": True, "duplicate": not new}, 201 if new else 200)

    @app.post("/incidents/{incident_id}/links/{other_id}/split")
    def split(who: OnCall, incident_id: Id, other_id: Id, body: Body) -> JSONResponse:
        wanted = _parse(SplitRequest, body)
        if not store.split(incident_id, other_id, wanted.reason, who.name):
            raise Problem(404, "not_found", "these two are not linked")
        audit.info("caller=%s split=%s,%s", who.name, incident_id, other_id)
        return JSONResponse({"linked": False})

    return app
