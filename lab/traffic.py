"""Fixed business load through StreamHub's own API: authors publish, fans read their following feed.

Both run open loop: a slow server does not slow the arrivals down, so it cannot hide its own delay. If the
generator itself cannot keep up, it says so in `broken` and the run is void.
"""

import random
import threading
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Literal, Self

import httpx

from lab import seed
from lab.clock import now
from lab.config import SERVICE_PORTS

API = f"http://127.0.0.1:{SERVICE_PORTS['api']}/api/v1"
Mode = Literal["PUSH", "PULL"]
WORKERS = 16
MAX_WAITING = 100  # requests per kind; about two seconds of the largest rate used
FEED_PAGE = 50
FEED_PAGES = 5


@dataclass
class Publication:
    author: int
    fan: int  # the last one the fan-out serves
    at: float  # when the request was due; all times are lab.clock seconds
    tracked: bool  # about five per second are followed to the fan's screen
    video: str | None = None  # None: not answered yet, or rejected
    accepted_at: float | None = None
    rejected: bool = False
    delivered_at: float | None = None  # in the fan's inbox (PUSH) or the author's outbox (PULL)
    seen_at: float | None = None  # in a feed response the fan got


@dataclass
class Read:
    at: float
    ms: float | None = None  # until the first page; None: no answer yet
    done_at: float | None = None  # all pages
    ok: bool = False


class Client:
    """One signed-in lab account per user."""

    def __init__(self, users: list[int]) -> None:
        limits = httpx.Limits(max_connections=2 * WORKERS)
        self._http = httpx.Client(base_url=API, timeout=10, limits=limits)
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

    def feed(self, user: int, cursor: str | None = None, size: int = 10) -> dict[str, Any]:
        params = {"size": size} | ({"cursor": cursor} if cursor else {})
        response = self._http.get("/feed/following", params=params, headers=self._headers(user))
        response.raise_for_status()
        return response.json()["data"]

    def close(self) -> None:
        self._http.close()


def rounds(users: Sequence[int]) -> Iterator[int]:
    """Everybody once per round, in changing order.

    A fixed order keeps step with the other rates: every publication would wait equally long for its reader,
    and at 50 per second all tracked ones would belong to a single fan.
    """
    order = random.Random(0)
    while True:
        yield from order.sample(users, len(users))


class Traffic:
    """Runs from __enter__ to __exit__. publish_rate may be changed in between."""

    def __init__(self, mode: Mode, publish_rate: float, read_rate: float) -> None:
        self.mode = mode
        self.publish_rate = publish_rate
        self.read_rate = read_rate
        self.publications: list[Publication] = []
        self.reads: list[Read] = []
        self.broken: list[str] = []  # why the generator is no longer trustworthy
        self._tracked: list[Publication] = []
        self._authors = list(seed.PUSH_AUTHORS if mode == "PUSH" else seed.PULL_AUTHORS)
        self._last_fan = {author: max(seed.fans_of(author)) for author in self._authors}
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

    def __enter__(self) -> Self:
        self._client = Client([*self._authors, *seed.READERS])
        # Separate workers: slow reads must not delay the publications, or the other way round.
        self._pools = [ThreadPoolExecutor(WORKERS) for _ in range(2)]
        authors, readers = rounds(self._authors), rounds(seed.READERS)
        jobs: list[tuple[Any, ...]] = [
            (
                self._arrivals,
                self._pools[0],
                lambda: self.publish_rate,
                lambda at: self._publish(next(authors), at),
            ),
            (
                self._arrivals,
                self._pools[1],
                lambda: self.read_rate,
                lambda at: self._read(next(readers), at),
            ),
            (self._probe,),
        ]
        for job in jobs:
            thread = threading.Thread(target=self._watched, args=job, daemon=True)
            thread.start()
            self._threads.append(thread)
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        for thread in self._threads:
            thread.join(10)
        for pool in self._pools:
            pool.shutdown(cancel_futures=True)
        self._client.close()

    def _watched(self, job: Callable[..., None], *args: Any) -> None:
        """A dead generator must not look like a quiet system."""
        try:
            job(*args)
        except Exception as error:
            self.broken.append(f"{type(error).__name__}: {error}")

    def _arrivals(
        self,
        pool: ThreadPoolExecutor,
        rate: Callable[[], float],
        arrive: Callable[[float], Callable[[], None]],
    ) -> None:
        waiting = threading.BoundedSemaphore(MAX_WAITING)

        def work(request: Callable[[], None]) -> None:
            try:
                self._watched(request)
            finally:
                waiting.release()

        due = now()
        while not self._stop.is_set():
            if not waiting.acquire(blocking=False):
                raise RuntimeError(
                    f"{MAX_WAITING} requests are waiting, the load is no longer the planned one"
                )
            pool.submit(work, arrive(due))
            due += 1 / rate()
            self._stop.wait(max(0, due - now()))

    def _publish(self, author: int, at: float) -> Callable[[], None]:
        tracked = not self._tracked or at - self._tracked[-1].at >= 0.2 - 1e-6
        publication = Publication(author, self._last_fan[author], at, tracked)
        self.publications.append(publication)
        if tracked:
            self._tracked.append(publication)

        def send() -> None:
            try:
                video = self._client.publish(author)
                publication.video, publication.accepted_at = video, now()
            except httpx.HTTPError:
                publication.rejected = True

        return send

    def _read(self, user: int, at: float) -> Callable[[], None]:
        read = Read(at)
        self.reads.append(read)

        def send() -> None:
            mine = [p for p in list(self._tracked) if p.fan == user and p.seen_at is None]
            cursor = None
            try:
                for _ in range(FEED_PAGES):
                    page = self._client.feed(user, cursor, FEED_PAGE)
                    answered = now()
                    if read.ms is None:
                        read.ms = (answered - at) * 1000
                    videos = {item["videoId"] for item in page["items"]}
                    for p in mine:
                        if p.video in videos and p.seen_at is None:
                            p.seen_at = answered
                    cursor = page["nextCursor"]
                    # Go on only for a video that was delivered and is not on the pages so far.
                    if cursor is None or all(p.seen_at or not p.delivered_at for p in mine):
                        break
                read.ok = True
            except httpx.HTTPError:
                pass  # not ok
            read.done_at = now()

        return send

    def _probe(self) -> None:
        redis = seed.app_redis()
        while not self._stop.wait(0.2):
            pending = [p for p in list(self._tracked) if p.video and p.delivered_at is None]
            if not pending:
                continue
            pipeline = redis.pipeline()
            for p in pending:
                pipeline.zscore(f"inbox:{p.fan}" if self.mode == "PUSH" else f"outbox:{p.author}", p.video)
            scores = pipeline.execute()
            answered = now()
            for p, score in zip(pending, scores, strict=True):
                if score is not None:
                    p.delivered_at = answered
