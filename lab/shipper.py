"""Sends the JSON log files of the StreamHub services to Loki: python -m lab.shipper, started by "lab up".

It runs next to the services and not in a container. Docker on macOS does not show a container what a process
of the machine adds to a file that it keeps open, so a collector in there finds nothing and says nothing.

After everything up to the end of a file has been stored, a heartbeat is stored, too. Only that tells a
service that logged nothing from one whose lines are missing.
"""

import json
import os
import time
from collections import defaultdict
from collections.abc import Iterator
from datetime import datetime
from io import FileIO
from pathlib import Path

import httpx

from lab.config import AGENT_ENV, LOGS, SERVICE_PORTS

URL = AGENT_ENV["ROOTCAUSE_LOKI_URL"]
PERIOD = 0.5  # seconds
MARGIN = 1.0  # seconds between the time of a line and the moment when it is certainly in the file
BATCH = 1_000_000  # bytes; Loki takes 4 MB at once


def nanos(at: float) -> int:
    return round(at * 1_000_000) * 1000


class Tail:
    """The complete lines of one file, also across a rollover: what the old file still holds comes first."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._file: FileIO | None = None
        self._rest = b""

    @property
    def found(self) -> bool:
        return self._file is not None

    def read(self) -> Iterator[bytes]:
        while True:
            yield from self._more()
            try:
                current = os.stat(self._path).st_ino
            except FileNotFoundError:
                return
            if self._file and os.fstat(self._file.fileno()).st_ino == current:
                return
            if self._file:
                yield from self._more()  # written between the last look and the rollover
                self._file.close()
            self._file, self._rest = self._path.open("rb", buffering=0), b""

    def _more(self) -> Iterator[bytes]:
        while self._file and (chunk := self._file.read(BATCH)):
            *lines, self._rest = (self._rest + chunk).split(b"\n")
            yield from lines


class Shipper:
    def __init__(self, service: str, path: Path, http: httpx.Client) -> None:
        self._service = service
        self._tail = Tail(path)
        self._http = http
        self._stored = self._last_heartbeat()  # by an earlier shipper, with everything before it

    def _last_heartbeat(self) -> int:
        query = f'{{service="{self._service}", collector="heartbeat"}}'
        params = {"query": query, "limit": 1, "since": "24h"}
        answer = self._http.get(f"{URL}/loki/api/v1/query_range", params=params).raise_for_status().json()
        return max((int(at) for s in answer["data"]["result"] for at, _ in s["values"]), default=0)

    def round(self) -> None:
        at = nanos(time.time() - MARGIN)
        streams: dict[str, list[tuple[str, str]]] = defaultdict(list)
        size = 0
        for line in self._tail.read():
            try:
                entry = json.loads(line)
                written = nanos(datetime.fromisoformat(entry["@timestamp"]).timestamp())
            except ValueError:  # a service that was killed can leave half a line
                print(f"skipped an unreadable line of {self._service}: {line[:200]!r}", flush=True)
                continue
            if written < self._stored:
                continue
            streams[entry["level"]].append((str(written), line.decode()))
            size += len(line)
            if size > BATCH:
                self._push(streams)
                streams.clear()
                size = 0
        if streams:
            self._push(streams)
        if self._tail.found:
            self._send([({"collector": "heartbeat"}, [(str(at), "read to the end")])])

    def _push(self, streams: dict[str, list[tuple[str, str]]]) -> None:
        self._send([({"level": level}, values) for level, values in streams.items()])

    def _send(self, streams: list[tuple[dict[str, str], list[tuple[str, str]]]]) -> None:
        """Until Loki has it. What it refuses ends the shipper: without heartbeats nobody trusts the rest."""
        own = {"service": self._service}
        body = {"streams": [{"stream": own | labels, "values": values} for labels, values in streams]}
        while True:
            try:
                answer = self._http.post(f"{URL}/loki/api/v1/push", json=body)
            except httpx.TransportError:
                time.sleep(PERIOD)
                continue
            if answer.status_code in (429, 500, 502, 503, 504):
                time.sleep(PERIOD)
                continue
            if answer.is_error:
                raise SystemExit(f"loki refused lines of {self._service}: {answer.text}")
            return


def ready(http: httpx.Client) -> None:
    while True:
        try:
            if http.get(f"{URL}/ready").is_success:
                return
        except httpx.TransportError:
            pass
        time.sleep(PERIOD)


def main() -> None:
    with httpx.Client(timeout=10) as http:
        ready(http)
        names = [f"streamhub-{name}" for name in SERVICE_PORTS]
        shippers = [Shipper(name, LOGS / f"{name}.json", http) for name in names]
        while True:
            started = time.monotonic()
            for shipper in shippers:
                shipper.round()
            time.sleep(max(0.0, PERIOD - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
