"""Spending limit of one incident. Every attempt to run a tool is booked here first,
retries included. A tool sends a small fixed number of
requests, and the time left caps how long they may take."""

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Literal

from rootcause.contracts.base import Budget

CostClass = Literal["cheap", "normal", "heavy"]


class BudgetMeter:
    def __init__(self, limit: Budget, clock: Callable[[], float] = time.monotonic) -> None:
        self._limit = limit
        self._clock = clock
        self._started = clock()
        self._calls = 0
        self._heavy = 0
        self._lock = threading.Lock()  # independent checks may run in parallel

    def reserve(self, cost: CostClass) -> str | None:
        """Books one request. Returns None, or which limit is used up; a refused request costs nothing."""
        with self._lock:
            if self._elapsed_ms() >= self._limit.wall_ms:
                return "time"
            if self._calls >= self._limit.calls:
                return "calls"
            if cost == "heavy" and self._heavy >= self._limit.heavy_calls:
                return "heavy calls"
            self._calls += 1
            self._heavy += cost == "heavy"
            return None

    def left(self) -> Budget:
        with self._lock:
            return Budget(
                calls=self._limit.calls - self._calls,
                heavy_calls=self._limit.heavy_calls - self._heavy,
                tokens=self._limit.tokens,
                wall_ms=max(0, self._limit.wall_ms - self._elapsed_ms()),
            )

    @contextmanager
    def at_most(self, wall_ms: int) -> Iterator[None]:
        """What is asked in here may take that long altogether, and never longer than the incident allows."""
        whole = self._limit
        end = min(whole.wall_ms, self._elapsed_ms() + wall_ms)
        self._limit = whole.model_copy(update={"wall_ms": end})
        try:
            yield
        finally:
            self._limit = whole

    def _elapsed_ms(self) -> int:
        return int((self._clock() - self._started) * 1000)
