"""Keeps earlier readings of MySQL's statement statistics. MySQL only has totals that grow, so what a query
cost in a time window can only be told by someone who read them at both ends of it."""

import os
import time
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

from pydantic import ValidationError

from rootcause.contracts.base import ErrorCode
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import models as m
from rootcause.tools.errors import ToolFailure
from rootcause.tools.readings import statements
from rootcause.tools.toolbox import Backend, Observation

TOOL = "mysql_top_digests"
PERIOD = 15  # seconds, as in a recording
KEEP = timedelta(minutes=90)
ARGS = m.TopDigestsArgs(limit=20)


class StatementHistory:
    """One file, written by one ``watch`` and read by any number of diagnoses."""

    def __init__(self, file: Path) -> None:
        self._file = file

    def readings(self) -> list[SnapshotReading]:
        try:
            lines = self._file.read_bytes().splitlines()
        except FileNotFoundError:
            return []
        except OSError as error:
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, "the statement history is unreadable") from error
        try:
            return [SnapshotReading.model_validate_json(line) for line in lines]
        except ValidationError as error:
            message = "the statement history is damaged"
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message) from error

    def add(self, seen: Observation) -> None:
        """Replaces the file as a whole, so that nobody reads half a line."""
        new = SnapshotReading(
            tool=TOOL,
            args=ARGS.model_dump(mode="json"),
            observed_at=seen.observed_at,
            available_at=seen.available_at,
            complete=seen.complete,
            data=seen.data.model_dump(mode="json"),
        )
        kept = [r for r in self.readings() if new.observed_at - r.observed_at <= KEEP]
        self._file.parent.mkdir(parents=True, exist_ok=True)
        draft = self._file.with_name(f"{self._file.name}.{os.getpid()}")
        draft.write_text("".join(f"{r.model_dump_json(exclude_defaults=True)}\n" for r in (*kept, new)))
        draft.replace(self._file)

    def window(self, args: m.TopDigestsArgs) -> Observation:
        assert args.window
        try:
            return statements(self.readings(), args.window, args.limit)
        except ToolFailure as failure:
            if failure.code is not ErrorCode.NOT_IN_SNAPSHOT:
                raise
            message = "the statement statistics were not read before and after this window"
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message, no_data=True) from None


def watch(
    backend: Backend,
    history: StatementHistory,
    tell: Callable[[str], None],
    rounds: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Until it is stopped. A reading that fails is left out: the windows that need it stay unanswered."""
    done = 0
    while rounds is None or done < rounds:
        started = time.monotonic()
        try:
            history.add(backend.run(TOOL, ARGS, PERIOD / 3))
        except ToolFailure as failure:
            tell(f"{backend.now():%H:%M:%S} {failure.code}: {failure.message}")
        done += 1
        if done != rounds:
            sleep(max(0.0, PERIOD - (time.monotonic() - started)))
