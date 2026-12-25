"""``python -m rootcause``: one complaint in, one report out. Reads only, and never asks a model."""

import argparse
import json
import logging
import re
import secrets
import sys
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from psycopg import Error as DatabaseError
from psycopg.conninfo import conninfo_to_dict
from pydantic import ValidationError
from pydantic_settings import BaseSettings

from rootcause.config import ReadOnlySettings, ServiceSettings
from rootcause.contracts.base import Budget
from rootcause.contracts.incident import Incident, IncidentRequest, ObservationContext, Scope, Subject
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.table import RULES, RULES_HASH
from rootcause.incidents import Refused, opened, windows
from rootcause.render import as_text
from rootcause.tools import snapshot
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
from rootcause.tools.history import BusyError, StatementHistory, watch
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Backend, Toolbox

SESSION = timedelta(minutes=30)  # of an MCP client, which thinks between its questions
UNITS = {"s": "seconds", "m": "minutes", "h": "hours"}


def duration(text: str) -> timedelta:
    if not (parts := re.fullmatch(r"(\d{1,4})([smh])", text)):
        raise argparse.ArgumentTypeError(f"{text!r} is not a duration like 90s, 5m or 1h")
    return timedelta(**{UNITS[parts[2]]: int(parts[1])})


def since(text: str) -> datetime | timedelta:
    """A moment, or how long ago it was."""
    try:
        at = datetime.fromisoformat(text)
    except ValueError:
        return duration(text)
    if at.tzinfo is None:
        raise argparse.ArgumentTypeError(f"{text!r} needs a time zone, such as Z or +08:00")
    return at.astimezone(UTC)


def incident_of(options: argparse.Namespace, now: datetime) -> tuple[Incident, Scope]:
    try:
        request = IncidentRequest(
            entry="complaint",
            symptom=options.symptom,
            observed_at=now,
            subject=Subject(viewer_id=options.viewer, author_id=options.author, video_id=options.video),
            context=ObservationContext(refresh=options.cursor is None, cursor=options.cursor),
        )
    except ValidationError as error:
        names = {str(problem["loc"][-1]).removesuffix("_id") for problem in error.errors()}
        raise Refused(f"not a valid value: {', '.join(sorted(names))}") from None
    if missing := request.missing_fields():
        names = [name.removeprefix("subject.").removesuffix("_id") for name in missing]
        raise Refused(f"{options.symptom} also needs {', '.join(f'--{name}' for name in names)}")
    baseline, window = windows(options.since, options.baseline, now)
    name = f"cli-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    # Whoever runs this holds the read-only accounts, so nobody else has to grant anything.
    return opened(name, request, baseline, window)


def investigate(incident: Incident, scope: Scope, backend: Backend, options: argparse.Namespace) -> None:
    allowed = SESSION if options.mcp else timedelta(minutes=2)
    wall_ms = int(allowed.total_seconds() * 1000)
    budget = Budget(calls=options.calls, heavy_calls=min(2, options.calls), tokens=0, wall_ms=wall_ms)
    tools = Toolbox(
        run_id=str(uuid.uuid4()),
        scope=scope,
        window=incident.window,
        baseline=incident.baseline,
        budget=BudgetMeter(budget),
        backend=backend,
    )
    if options.mcp:
        from rootcause.mcp_server import serve  # it takes a while to load, and no other command needs it

        serve(incident, tools, STRATEGIES[options.strategy])
        return
    report = STRATEGIES[options.strategy](incident, tools)
    if options.json:
        found = {
            "strategy": options.strategy,
            "rules_sha256": RULES_HASH,
            "incident": incident.model_dump(mode="json"),
            "report": report.model_dump(mode="json"),
            "evidence": [e.model_dump(mode="json") for e in tools.evidence.values()],
        }
        print(json.dumps(found, ensure_ascii=False, indent=2))
    else:
        print(as_text(report, tools.evidence))


def settings[T: BaseSettings](kind: type[T]) -> T:
    try:
        return kind()
    except ValidationError as error:  # it repeats the values, and one of them may be a password
        names = sorted({f"ROOTCAUSE_{str(problem['loc'][0]).upper()}" for problem in error.errors()})
        raise Refused(f"missing or invalid in the environment: {', '.join(names)}") from None


def diagnose(options: argparse.Namespace) -> None:
    from rootcause.tools.live import LiveBackend  # here, so that serve never loads it

    backend = LiveBackend(settings(ReadOnlySettings))
    incident, scope = incident_of(options, backend.now())
    investigate(incident, scope, backend, options)


def replay(options: argparse.Namespace) -> None:
    try:
        recorded = snapshot.load(options.folder)
        backend = ReplayBackend(recorded, unavailable=options.without)
    except (snapshot.SnapshotError, ValueError) as error:
        raise Refused(str(error)) from None
    investigate(recorded.incident, recorded.scope, backend, options)


def keep_watching(options: argparse.Namespace) -> None:
    connection = settings(ReadOnlySettings)
    if connection.statement_history is None:
        raise Refused("ROOTCAUSE_STATEMENT_HISTORY has to name the file to write")
    print(f"writing {connection.statement_history}, stop with Ctrl-C", file=sys.stderr, flush=True)
    from rootcause.tools.live import LiveBackend

    history = StatementHistory(connection.statement_history)
    try:
        watch(LiveBackend(connection), history, lambda text: print(text, file=sys.stderr, flush=True))
    except (BusyError, OSError, ToolFailure) as error:
        raise Refused(str(error)) from None


def serve(options: argparse.Namespace) -> None:
    import uvicorn  # these take a while to load, and no other command needs them

    from rootcause.alerts import AlertWatch
    from rootcause.api import build, load_principals
    from rootcause.store import Store

    config = settings(ServiceSettings)
    principals = load_principals(config.principals)
    address = config.database_url.get_secret_value()
    try:
        conninfo_to_dict(address)
    except DatabaseError:  # its text holds the address
        raise Refused("ROOTCAUSE_DATABASE_URL is not the address of a PostgreSQL database") from None
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    # It repeats the address, too. What fails is logged by its kind in api.py and alerts.py.
    logging.getLogger("psycopg.pool").setLevel(logging.CRITICAL)
    store = Store(address)
    try:
        store.prepare()
    except DatabaseError as error:  # its text may hold the address and the user
        store.close()
        raise Refused(f"the database does not answer: {type(error).__name__}") from None
    watch = None
    if config.prometheus_url:
        quiet = timedelta(seconds=config.alert_quiet_seconds)
        watch = AlertWatch(store, str(config.prometheus_url), config.alert_seconds, quiet)
    try:
        uvicorn.run(build(store, principals, watch), host=options.host, port=options.port)
    finally:
        store.close()


def new_token(options: argparse.Namespace) -> None:
    from rootcause.api import hashed

    token = secrets.token_urlsafe(32)
    print(f"token, shown only now: {token}\n\n[[principal]]\nname = {json.dumps(options.name)}")
    print(f'token_sha256 = "{hashed(token)}"\nviewers = "*"  # or a list of ids')


def show_rules(options: argparse.Namespace) -> None:
    print(f"rules.toml sha256 {RULES_HASH}")
    steps = RULES.feed_missing.steps
    for symptom, path in (("feed_missing", RULES.feed_missing), ("like_gap", RULES.like_gap)):
        print(f"\n{symptom}：{len(path.causes)} 种根因")
        if path is RULES.feed_missing:
            print(f"  {len(steps)} 个分支，按顺序：")
            for step in steps:
                print(f"    如果 {' 且 '.join(step.when)}，核验 {step.cause}")
        for cause in path.causes:
            print(f"  {cause.type}（{cause.target}）：{cause.title}")


def parser() -> argparse.ArgumentParser:
    how = argparse.ArgumentParser(add_help=False)
    how.add_argument(
        "--strategy",
        choices=STRATEGIES,
        default="search",
        help="search: rules, then the check that tells most causes apart (default); rules: rules only;"
        " fixed: all checks in one order",
    )
    how.add_argument("--calls", type=int, choices=range(1, 41), default=20, metavar="N", help="at most (20)")
    output = how.add_mutually_exclusive_group()
    output.add_argument("--json", action="store_true", help="the report with all of its evidence")
    output.add_argument(
        "--mcp",
        action="store_true",
        help="no report: offer the tools for this one incident to an MCP client, on stdin and stdout",
    )

    top = argparse.ArgumentParser(prog="python -m rootcause", description=__doc__)
    commands = top.add_subparsers(required=True, metavar="command")

    live = commands.add_parser(
        "diagnose", parents=[how], help="ask the running system, as set in ROOTCAUSE_*"
    )
    live.add_argument("symptom", choices=("feed_missing", "like_gap"))
    live.add_argument("--video", help="id of the video that is missing")
    live.add_argument("--viewer", help="id of the user who misses it")
    live.add_argument("--author", help="id of the author of the video")
    live.add_argument("--cursor", help="if it was missing from an older page of the feed")
    live.add_argument(
        "--since",
        type=since,
        default=timedelta(minutes=5),
        help="when the trouble began, or how long ago: 90s, 5m, 2026-12-23T10:00:00Z (5m). The time right"
        " before is taken for normal",
    )
    live.add_argument("--baseline", type=duration, help="how much of the time before to compare with")
    live.set_defaults(run=diagnose)

    old = commands.add_parser("replay", parents=[how], help="ask a recorded incident instead")
    old.add_argument("folder", type=Path)
    sources = sorted({source for spec in TOOLS.values() for source in spec.source.split("+")})
    old.add_argument("--without", action="append", default=[], choices=sources, help="as if this were down")
    old.set_defaults(run=replay)

    commands.add_parser(
        "watch", help="keep reading MySQL's statement statistics, which a slow query can only be told from"
    ).set_defaults(run=keep_watching)
    service = commands.add_parser("serve", help="take in complaints over HTTP, and alerts from Prometheus")
    service.add_argument("--host", default="127.0.0.1")
    service.add_argument("--port", type=int, default=18090)
    service.set_defaults(run=serve)
    token = commands.add_parser("token", help="make a token for a caller of serve")
    token.add_argument("name")
    token.set_defaults(run=new_token)
    commands.add_parser("rules", help="show the rule table and its hash").set_defaults(run=show_rules)
    return top


def main(arguments: Sequence[str] | None = None) -> int:
    """0: there is a report, whatever it says. 1: there is none. 2: wrong usage."""
    options = parser().parse_args(arguments)
    # The report names what did not answer, and nobody else reads along.
    if options.run in (diagnose, replay) and not options.mcp:
        logging.getLogger("rootcause.audit").setLevel(logging.ERROR)
    try:
        options.run(options)
    except Refused as refusal:
        print(f"error: {refusal}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0
