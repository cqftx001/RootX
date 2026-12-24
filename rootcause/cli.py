"""``python -m rootcause``: one complaint in, one report out. Reads only, and never asks a model."""

import argparse
import json
import logging
import re
import sys
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pydantic import ValidationError

from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import Budget, TimeWindow
from rootcause.contracts.incident import Incident, IncidentRequest, ObservationContext, Scope, Subject
from rootcause.diagnosis.engine import STRATEGIES
from rootcause.diagnosis.table import RULES, RULES_HASH
from rootcause.render import as_text
from rootcause.resources import INVENTORY
from rootcause.tools import snapshot
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
from rootcause.tools.history import BusyError, StatementHistory, watch
from rootcause.tools.live import LiveBackend
from rootcause.tools.models import METRIC_GRID
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Backend, Toolbox

SETTLED = timedelta(seconds=2)  # after which a scrape is stored for certain
SHORTEST, LONGEST = timedelta(seconds=15), timedelta(hours=1)
BASELINES = timedelta(seconds=30), timedelta(minutes=10)
SESSION = timedelta(minutes=30)  # of an MCP client, which thinks between its questions
UNITS = {"s": "seconds", "m": "minutes", "h": "hours"}


class Refused(Exception):
    """There will be no report. The text says why."""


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
    s = request.subject
    # Whoever runs this holds the read-only accounts, so nobody else has to grant anything. The diagnosis
    # still gets no further than the objects of this one complaint.
    scope = Scope(
        scope_ref=name,
        environment="lab",
        viewer_ids={s.viewer_id} - {None},
        author_ids={s.author_id} - {None},
        video_ids={s.video_id} - {None},
    )
    incident = Incident(
        **request.model_dump(),
        incident_id=name,
        window=window,
        baseline=baseline,
        services=sorted(INVENTORY.services),
        scope_ref=name,
    )
    return incident, scope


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


def settings() -> ReadOnlySettings:
    try:
        return ReadOnlySettings()
    except ValidationError as error:  # it repeats the values, and one of them may be a password
        names = sorted({f"ROOTCAUSE_{str(problem['loc'][0]).upper()}" for problem in error.errors()})
        raise Refused(f"missing or invalid in the environment: {', '.join(names)}") from None


def diagnose(options: argparse.Namespace) -> None:
    backend = LiveBackend(settings())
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
    connection = settings()
    if connection.statement_history is None:
        raise Refused("ROOTCAUSE_STATEMENT_HISTORY has to name the file to write")
    print(f"writing {connection.statement_history}, stop with Ctrl-C", file=sys.stderr, flush=True)
    history = StatementHistory(connection.statement_history)
    try:
        watch(LiveBackend(connection), history, lambda text: print(text, file=sys.stderr, flush=True))
    except (BusyError, OSError, ToolFailure) as error:
        raise Refused(str(error)) from None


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
    commands.add_parser("rules", help="show the rule table and its hash").set_defaults(run=show_rules)
    return top


def main(arguments: Sequence[str] | None = None) -> int:
    """0: there is a report, whatever it says. 1: there is none. 2: wrong usage."""
    options = parser().parse_args(arguments)
    if not getattr(options, "mcp", False):  # the report names what did not answer
        logging.getLogger("rootcause.audit").setLevel(logging.ERROR)
    try:
        options.run(options)
    except Refused as refusal:
        print(f"error: {refusal}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0
