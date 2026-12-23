"""Keeps earlier readings of MySQL's statement statistics. MySQL only has totals that grow, so what a query
cost in a time window can only be told by someone who read them at both ends of it."""

import contextlib
import fcntl
import time
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path

from rootcause.contracts.base import ErrorCode
from rootcause.contracts.snapshot import SnapshotReading
from rootcause.tools import models as m
from rootcause.tools.errors import ToolFailure
from rootcause.tools.readings import statements
from rootcause.tools.toolbox import Backend, Observation

TOOL = "mysql_top_digests"
PERIOD = 15  # seconds, as in a recording
MAX_AGE = 20  # seconds between the edge of a window and the reading before it; more, and one is missing
KEEP = timedelta(minutes=90)
ARGS = m.TopDigestsArgs(limit=20)


class BusyError(Exception):
    pass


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
            return [_read(line) for line in lines]
        except ValueError as error:
            message = "the statement history is damaged"
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message) from error

    @contextlib.contextmanager
    def only_writer(self) -> Iterator[None]:
        """Two of them would overwrite each other's readings."""
        self._file.parent.mkdir(parents=True, exist_ok=True)
        with self._file.with_name(f"{self._file.name}.lock").open("w") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise BusyError(f"{self._file} is already being written") from None
            yield

    def add(self, new: SnapshotReading) -> None:
        """Replaces the file as a whole, so that nobody reads half a line."""
        kept = [r for r in self.readings() if new.observed_at - r.observed_at <= KEEP]
        draft = self._file.with_name(f"{self._file.name}.new")
        draft.write_text("".join(f"{r.model_dump_json(exclude_defaults=True)}\n" for r in (*kept, new)))
        draft.replace(self._file)

    def window(self, args: m.TopDigestsArgs) -> Observation:
        assert args.window
        try:
            return statements(self.readings(), args.window, args.limit, MAX_AGE)
        except ToolFailure as failure:
            if failure.code not in (ErrorCode.NOT_IN_SNAPSHOT, ErrorCode.STALE_DATA):
                raise
            message = "the statement statistics were not read before and after this window"
            raise ToolFailure(ErrorCode.SOURCE_UNAVAILABLE, message, no_data=True) from None


def _read(line: bytes) -> SnapshotReading:
    reading = SnapshotReading.model_validate_json(line)
    if reading.tool != TOOL:
        raise ValueError(f"a reading of {reading.tool}")
    if reading.data is not None:
        m.DigestList.model_validate(reading.data)
    return reading


def _ask(backend: Backend) -> SnapshotReading:
    """A failure is kept, too. Otherwise an older reading would pass for the one that is missing."""
    about = {"tool": TOOL, "args": ARGS.model_dump(mode="json")}
    asked_at = backend.now()  # what a failed reading is about: until then the last one was good
    try:
        seen = backend.run(TOOL, ARGS, PERIOD / 3)
    except ToolFailure as failure:
        wrong = {"error": failure.code, "message": failure.message, "no_data": failure.no_data}
        return SnapshotReading(**about, observed_at=asked_at, available_at=backend.now(), **wrong)
    return SnapshotReading(
        **about,
        observed_at=seen.observed_at,
        available_at=seen.available_at,
        complete=seen.complete,
        data=seen.data.model_dump(mode="json"),
    )


def watch(
    backend: Backend,
    history: StatementHistory,
    tell: Callable[[str], None],
    rounds: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Until it is stopped."""
    done = 0
    with history.only_writer():
        while rounds is None or done < rounds:
            started = time.monotonic()
            history.add(new := _ask(backend))
            if new.error:
                tell(f"{new.observed_at:%H:%M:%S} {new.error}: {new.message}")
            done += 1
            if done != rounds:
                sleep(max(0.0, PERIOD - (time.monotonic() - started)))
