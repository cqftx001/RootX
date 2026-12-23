"""Fixed business load through StreamHub's own API: authors publish, fans read their following feed.

Both run open loop: a slow server does not slow the arrivals down, so it cannot hide its own delay.
"""

import itertools
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Literal, Self

import httpx

from lab import seed
from lab.config import SERVICE_PORTS

API = f"http://127.0.0.1:{SERVICE_PORTS['api']}/api/v1"
Mode = Literal["PUSH", "PULL"]


@dataclass
class Publication:
    author: int
    at: float  # when the request was due; all times are epoch seconds
    tracked: bool  # the probe follows about five per second to the last fan
    video: str | None = None  # None: not answered yet, or rejected
    rejected: bool = False
    visible_at: float | None = None


@dataclass
class Read:
    at: float
    ms: float
    ok: bool


class Client:
    """One signed-in lab account per user."""

    def __init__(self, users: list[int]) -> None:
        self._http = httpx.Client(base_url=API, timeout=10, limits=httpx.Limits(max_connections=40))
        with ThreadPoolExecutor(8) as pool:
            self._tokens = dict(zip(users, pool.map(self._sign_in, users), strict=True))

    def _sign_in(self, user: int) -> str:
        body = {"email": seed.email(user), "password": seed.PASSWORD}
        response = self._http.post("/auth/login", json=body)
        response.raise_for_status()
        return response.json()["data"]["accessToken"]

    def _headers(self, user: int) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._tokens[user]}"}

    def publish(self, author: int) -> str:
        body = {"md5": seed.MEDIA_MD5, "size": seed.MEDIA_SIZE, "title": "lab"}
        response = self._http.post("/videos/upload/init", json=body, headers=self._headers(author))
        response.raise_for_status()
        return response.json()["data"]["videoId"]

    def feed(self, user: int, cursor: str | None = None, size: int = 10) -> dict:
        params = {"size": size} | ({"cursor": cursor} if cursor else {})
        response = self._http.get("/feed/following", params=params, headers=self._headers(user))
        response.raise_for_status()
        return response.json()["data"]

    def close(self) -> None:
        self._http.close()


class Traffic:
    """Runs from __enter__ to __exit__. publish_rate may be changed in between."""

    def __init__(self, mode: Mode, publish_rate: float, read_rate: float) -> None:
        self.mode = mode
        self.publish_rate = publish_rate
        self.read_rate = read_rate
        self.publications: list[Publication] = []
        self.reads: list[Read] = []
        self.broken: list[str] = []  # why a generator stopped; the measurements are worthless then
        self._authors = list(seed.PUSH_AUTHORS if mode == "PUSH" else seed.PULL_AUTHORS)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def __enter__(self) -> Self:
        self._client = Client([*self._authors, *seed.READERS])
        self._pool = ThreadPoolExecutor(32)
        authors, readers = itertools.cycle(self._authors), itertools.cycle(seed.READERS)
        for target, args in (
            (self._arrivals, (lambda: self.publish_rate, lambda due: self._publish(next(authors), due))),
            (self._arrivals, (lambda: self.read_rate, lambda due: self._read(next(readers), due))),
            (self._probe, ()),
        ):
            thread = threading.Thread(target=self._guard, args=(target, *args), daemon=True)
            thread.start()
            self._threads.append(thread)
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(10)
        self._pool.shutdown(cancel_futures=True)
        self._client.close()

    def _guard(self, target: Callable[..., None], *args: object) -> None:
        try:
            target(*args)
        except Exception as error:  # a dead generator must not look like a quiet system
            self.broken.append(f"{type(error).__name__}: {error}")

    def _arrivals(self, rate: Callable[[], float], arrive: Callable[[float], None]) -> None:
        due = time.time()
        while not self._stop.is_set():
            arrive(due)
            due += 1 / rate()
            self._stop.wait(max(0, due - time.time()))

    def _publish(self, author: int, due: float) -> None:
        last = next((p.at for p in reversed(self.publications) if p.tracked), 0)
        publication = Publication(author, due, tracked=due - last >= 0.2)
        self.publications.append(publication)

        def send() -> None:
            try:
                publication.video = self._client.publish(author)
            except httpx.HTTPError:
                publication.rejected = True

        self._pool.submit(send)

    def _read(self, user: int, due: float) -> None:
        def send() -> None:
            try:
                self._client.feed(user)
                ok = True
            except httpx.HTTPError:
                ok = False
            self.reads.append(Read(due, (time.time() - due) * 1000, ok))

        self._pool.submit(send)

    def _probe(self) -> None:
        """PUSH: in the inbox of the fan served last. PULL: in the author's outbox, which fans merge."""
        redis = seed.app_redis()
        last_fan = {author: max(seed.fans_of(author)) for author in self._authors}
        while not self._stop.wait(0.2):
            pending = [p for p in list(self.publications) if p.tracked and p.video and p.visible_at is None]
            if not pending:
                continue
            pipeline = redis.pipeline()
            for p in pending:
                key = f"inbox:{last_fan[p.author]}" if self.mode == "PUSH" else f"outbox:{p.author}"
                pipeline.zscore(key, p.video)
            now = time.time()
            for p, score in zip(pending, pipeline.execute(), strict=True):
                if score is not None:
                    p.visible_at = now
