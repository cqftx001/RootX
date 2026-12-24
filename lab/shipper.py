"""Sends the JSON log files of the StreamHub services to Loki: python -m lab.shipper, started by "lab up".

It runs next to the services and not in a container. Docker on macOS does not show a container what a process
of the machine adds to a file that it keeps open, so a collector in there finds nothing and says nothing.

After everything up to the end of a file has been stored, a heartbeat is stored, too. It says from when on
nothing is missing. Only that tells a service that logged nothing from one whose lines are lost.

A store that was emptied takes the next heartbeat, too. So each one names an anchor, which was stored before
all it speaks for and is never sent again. Without its anchor a heartbeat counts for nothing.
"""

import json
import os
import time
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime
from io import FileIO
from pathlib import Path
from typing import Any

import httpx

from lab.config import AGENT_ENV, LOGS, SERVICE_PORTS

URL = AGENT_ENV["ROOTCAUSE_LOKI_URL"]
PERIOD = 0.5  # seconds
MARGIN = 1.0  # seconds between the time of a line and the moment when it is certainly in the file
PATIENCE = 10.0  # seconds; if nobody looked for longer, a file may have been rolled over more than once
BATCH = 1_000_000  # bytes, also of a single line; Loki takes 4 MB at once


def nanos(at: float) -> int:
    return round(at * 1_000_000) * 1000


class Emptied(Exception):
    """Loki no longer holds what it was sent."""


class Tail:
    """The complete lines of one file, also across a rollover: what the old file still holds comes first."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._file: FileIO | None = None
        self._rest = b""
        self._looked = 0.0

    @property
    def at_end(self) -> bool:
        """Of a line, too: the rest of one that was cut may never come."""
        return self._file is not None and not self._rest

    def read(self) -> Iterator[bytes | None]:
        """None: here lines may be missing."""
        while True:
            yield from self._more()
            try:
                current = os.stat(self._path)
            except FileNotFoundError:
                return
            gap = self._file is None
            if self._file:
                if os.fstat(self._file.fileno()).st_ino == current.st_ino:
                    if current.st_size >= self._file.tell():
                        self._looked = time.monotonic()
                        return
                    gap = True  # it was cut
                else:
                    yield from self._more()  # written between the last look and the rollover
                    gap = bool(self._rest) or time.monotonic() - self._looked > PATIENCE
                self._file.close()
            self._file, self._rest = self._path.open("rb", buffering=0), b""
            self._looked = time.monotonic()
            if gap:
                yield None

    def _more(self) -> Iterator[bytes]:
        while self._file and (chunk := self._file.read(BATCH)):
            *lines, self._rest = (self._rest + chunk).split(b"\n")
            yield from lines


class Shipper:
    def __init__(self, service: str, path: Path, http: httpx.Client) -> None:
        self._service = service
        self._path = path
        self._http = http
        self._begin()

    def _begin(self) -> None:
        self._tail = Tail(self._path)
        self._since: int | None = None  # from here on every line is stored
        # What an earlier shipper was sure of: nothing is missing between the two.
        self._sure_since, self._stored, self._anchor = self._last_heartbeat() or (0, 0, 0)
        self._last = self._stored  # heartbeat
        if not self._anchor:
            self._anchor = nanos(time.time())
            # Loki says yes to an entry without a text, and drops it.
            self._send([({"collector": "anchor"}, [(str(self._anchor), "anchor")])])

    def round(self) -> None:
        try:
            self._round()
        except Emptied:
            print(f"loki lost the lines of {self._service}, sending them again", flush=True)
            self._begin()

    def _round(self) -> None:
        at = nanos(time.time() - MARGIN)
        streams: dict[str, list[tuple[str, str]]] = defaultdict(list)
        size = 0
        for line in self._tail.read():
            if line is None:
                self._since = None
                continue
            try:
                written, level = self._parse(line)
            except (ValueError, KeyError, TypeError):  # a service that was killed can leave half a line
                print(f"skipped an unreadable line of {self._service}: {line[:200]!r}", flush=True)
                self._since = None
                continue
            if self._since is None:
                # Something before this line may be missing, unless it had been stored already.
                since = written + nanos(MARGIN)
                self._since = self._sure_since if since <= self._stored else since
            if written < self._stored:
                continue
            streams[level].append((str(written), line.decode()))
            size += len(line)
            if size > BATCH:
                self._push(streams)
                streams.clear()
                size = 0
                self._beat(written - nanos(MARGIN))
        if streams:
            self._push(streams)
        if self._tail.at_end:
            self._beat(at)

    def _parse(self, line: bytes) -> tuple[int, str]:
        if len(line) > BATCH:
            raise ValueError("too long")
        entry = json.loads(line)
        # What the agent reads, so that one line without it does not spoil the answers.
        level, *_ = (entry[name] + "" for name in ("level", "logger_name", "message"))
        return nanos(datetime.fromisoformat(entry["@timestamp"]).timestamp()), level

    def _push(self, streams: dict[str, list[tuple[str, str]]]) -> None:
        self._send([({"level": level}, values) for level, values in streams.items()])

    def _beat(self, at: int) -> None:
        if self._since is None or at <= max(self._since, self._last):
            return
        if not self._holds(self._anchor):
            raise Emptied
        self._send([({"collector": "heartbeat"}, [(str(at), f"{self._since} {self._anchor}")])])
        self._last = at

    def _last_heartbeat(self) -> tuple[int, int, int] | None:
        """From when, until when, and its anchor. None: there is none that counts."""
        for at, text in self._find("heartbeat", since="168h"):
            since, anchor = map(int, text.split())
            if self._holds(anchor):
                return since, int(at), anchor
        return None

    def _holds(self, anchor: int) -> bool:
        return bool(self._find("anchor", start=anchor, end=anchor + 1000))

    def _find(self, collector: str, **span: Any) -> list[tuple[str, str]]:
        params = {"query": f'{{service="{self._service}", collector="{collector}"}}', "limit": 1} | span
        answer = self._ask("GET", "query_range", params=params)
        return [value for stream in answer.json()["data"]["result"] for value in stream["values"]]

    def _send(self, streams: list[tuple[dict[str, str], list[tuple[str, str]]]]) -> None:
        own = {"service": self._service}
        body = {"streams": [{"stream": own | labels, "values": values} for labels, values in streams]}
        self._ask("POST", "push", json=body)

    def _ask(self, method: str, path: str, **content: Any) -> httpx.Response:
        """Until Loki answers. What it refuses ends the shipper: without heartbeats nobody trusts the rest."""
        waiting = ""
        while True:
            try:
                answer = self._http.request(method, f"{URL}/loki/api/v1/{path}", **content)
            except httpx.TransportError as error:
                trouble = type(error).__name__
            else:
                if answer.is_success:
                    return answer
                if answer.status_code not in (429, 500, 502, 503, 504):
                    raise SystemExit(f"loki refused a request for {self._service}: {answer.text}")
                trouble = str(answer.status_code)
            if trouble != waiting:
                now = datetime.now(UTC).isoformat(timespec="seconds")
                print(f"{now} {self._service}: waiting for loki, {trouble}", flush=True)
                waiting = trouble
            time.sleep(PERIOD)


def main() -> None:
    with httpx.Client(timeout=10) as http:
        names = [f"streamhub-{name}" for name in SERVICE_PORTS]
        shippers = [Shipper(name, LOGS / f"{name}.json", http) for name in names]
        while True:
            started = time.monotonic()
            for shipper in shippers:
                shipper.round()
            time.sleep(max(0.0, PERIOD - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
