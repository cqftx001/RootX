"""The injected faults. Each one is confirmed and undone with accounts the agent does not have."""

import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any, ClassVar

from lab import probe, seed, services
from lab.probe import Probe
from lab.stages import Stage
from lab.traffic import Traffic
from rootcause.resources import INVENTORY


class NotConfirmed(Exception):
    """The lab is not in the state the injection or the recovery should have produced."""


class Fault(ABC):
    type: ClassVar[str]
    target: ClassVar[str]
    recovery: ClassVar[str]  # what recover() does, for the record

    @property
    def causes(self) -> list[dict[str, str]]:
        return [{"type": self.type, "target": self.target}]

    @abstractmethod
    def inject(self, traffic: Traffic) -> None: ...

    def add(self, source: Probe, begins: Callable[[], None]) -> dict[str, Any]:
        """The second part of a fault that has one, called during the symptom stage. ``begins`` is told right
        before anything is changed."""
        return {}

    @abstractmethod
    def verify_injected(self) -> dict[str, Any]:
        """Raw values that prove the change, or NotConfirmed."""

    @abstractmethod
    def recover(self) -> None:
        """Safe to repeat, and works from a new process: an interrupted run is recovered by the next one."""

    @abstractmethod
    def verify_recovered(self) -> dict[str, Any]: ...

    @abstractmethod
    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        """Observations that tell this fault from the others with the same symptom."""


def slow_follower_query(baseline: Stage, symptom: Stage) -> bool:
    return bool(
        baseline.rows_per_query
        and symptom.rows_per_query
        and symptom.rows_per_query >= 10 * baseline.rows_per_query
    )


class MissingIndex(Fault):
    type = "mysql.missing_index"
    target = "user_follow.idx_followers"
    recovery = "ALTER TABLE user_follow ADD INDEX idx_followers (followee_id, follower_id)"
    table, index = target.split(".")

    def inject(self, traffic: Traffic) -> None:
        with probe.root_connection() as connection, connection.cursor() as cursor:
            cursor.execute(f"ALTER TABLE streamhub.{self.table} DROP INDEX {self.index}")

    def verify_injected(self) -> dict[str, Any]:
        return self._expect([self.index])

    def recover(self) -> None:
        if self.index not in probe.missing_indexes(self.table):
            return
        columns = ", ".join(INVENTORY.tables[self.table][self.index])
        with probe.root_connection() as connection, connection.cursor() as cursor:
            cursor.execute(f"ALTER TABLE streamhub.{self.table} ADD INDEX {self.index} ({columns})")

    def verify_recovered(self) -> dict[str, Any]:
        return self._expect([])

    def _expect(self, wanted: list[str]) -> dict[str, Any]:
        missing = probe.missing_indexes(self.table)
        if missing != wanted:
            raise NotConfirmed(f"missing indexes are {missing}, expected {wanted}")
        return {"missing_indexes": missing, "follower_plan": probe.follower_plan(seed.PUSH_AUTHORS[0])}

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {
            "follower_query_examines_10x_rows": slow_follower_query(baseline, symptom),
            "consumer_is_alive": symptom.min_members > 0 and symptom.consume_rate > 0,
            # Not just slower than the arrivals: a harmless peak on top would look like that, too.
            "consumer_is_slower_than_before": symptom.consume_rate < 0.8 * baseline.consume_rate,
        }


class WorkerDown(Fault):
    type = "kafka.consumer_down"
    target = "streamhub-worker"
    recovery = "stop the worker if it still runs, then start it"

    def inject(self, traffic: Traffic) -> None:
        services.stop("worker")

    def verify_injected(self) -> dict[str, Any]:
        members = wait_for_members(0)
        if services.owned_pid("worker") or services.healthy("worker"):
            raise NotConfirmed("the worker still runs")
        return {"worker_healthy": False, "members": members}

    def recover(self) -> None:
        # An interrupted injection may have signalled a worker that still answers and is about to exit.
        services.stop("worker")
        services.start("worker")

    def verify_recovered(self) -> dict[str, Any]:
        members = wait_for_members(1)
        if not services.healthy("worker"):
            raise NotConfirmed("the worker is not healthy")
        return {"worker_healthy": True, "members": members}

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {
            "group_has_no_members": symptom.max_members == 0,
            "nothing_is_consumed": symptom.consume_rate == 0,
            "arrivals_did_not_rise": symptom.produce_rate < 1.5 * baseline.produce_rate,
        }


class PublishSurge(Fault):
    type = "traffic.surge"
    target = "video.published"
    recovery = "authors publish at the normal rate again"

    def __init__(self, rate: float) -> None:
        self.rate = rate
        self._traffic: Traffic | None = None
        self._normal = 0.0

    def inject(self, traffic: Traffic) -> None:
        self._traffic, self._normal = traffic, traffic.publish_rate
        traffic.publish_rate = self.rate

    def verify_injected(self) -> dict[str, Any]:
        measured = produce_rate(seconds=5)
        if measured < 2 * self._normal:
            raise NotConfirmed(f"{measured:.1f} events/s arrive, normal is {self._normal}")
        return {"measured_produce_rate": round(measured, 2)}

    def recover(self) -> None:
        if self._traffic:  # otherwise the process that made the surge is gone, and the surge with it
            self._traffic.publish_rate = self._normal

    def verify_recovered(self) -> dict[str, Any]:
        # Accepted uploads still pass the transcoder for a moment after the authors have stopped.
        limit = max(1.5 * self._normal, 1)
        deadline = time.monotonic() + 60
        while (measured := produce_rate(seconds=5)) > limit:
            if time.monotonic() > deadline:
                raise NotConfirmed(f"{measured:.1f} events/s still arrive")
        return {"measured_produce_rate": round(measured, 2)}

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {
            "arrivals_doubled": symptom.produce_rate >= 2 * baseline.produce_rate,
            # At least five seconds of normal traffic; without it the delay arose somewhere else.
            "events_are_waiting": symptom.max_lag - baseline.max_lag >= 5 * baseline.produce_rate,
            "consumer_is_not_slower_than_before": symptom.consume_rate >= baseline.consume_rate,
            "follower_query_is_unchanged": symptom.rows_per_query is not None
            and baseline.rows_per_query is not None
            and symptom.rows_per_query < 2 * baseline.rows_per_query,
        }


class IndexThenWorker(MissingIndex):
    """Two independent faults: the query is slow at first, later nobody asks it any more. Undoing either one
    alone leaves the other, and each of them delays the feed by itself (F01 and F08 of the samples)."""

    recovery = f"{MissingIndex.recovery}; {WorkerDown.recovery}"

    def __init__(self) -> None:
        self._worker = WorkerDown()
        self._first: probe.Reading | None = None
        self._slow_rate: float | None = None

    @property
    def causes(self) -> list[dict[str, str]]:
        return [*super().causes, *self._worker.causes]

    def verify_injected(self) -> dict[str, Any]:
        self._first = Probe().reading()
        return super().verify_injected()

    def add(self, source: Probe, begins: Callable[[], None]) -> dict[str, Any]:
        last = source.reading()
        self._slow_rate = (last.consumed - self._first.consumed) / (last.at - self._first.at)
        begins()
        services.stop("worker")
        return self._worker.verify_injected() | {"consume_rate_until_then": round(self._slow_rate, 2)}

    def recover(self) -> None:
        super().recover()  # first, so that the new worker finds the index
        self._worker.recover()

    def verify_recovered(self) -> dict[str, Any]:
        return super().verify_recovered() | self._worker.verify_recovered()

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {
            "follower_query_examines_10x_rows": slow_follower_query(baseline, symptom),
            "consumer_was_slower_while_it_ran": self._slow_rate is not None
            and 0 < self._slow_rate < 0.8 * baseline.consume_rate,
            "then_the_group_lost_its_member": symptom.max_members > 0 and symptom.min_members == 0,
            "arrivals_did_not_rise": symptom.produce_rate < 1.5 * baseline.produce_rate,
        }


class PullRelationGap(Fault):
    """The fans still follow, but their sets of PULL authors have lost the entries. Nothing in StreamHub
    rebuilds them: the feed simply never asks these authors."""

    type = "feed.pull_relation_gap"
    target = "pull_follow"
    recovery = "SADD pull_follow:<fan> <author> for the readers, from the same rule that seeded them"

    def _pairs(self) -> list[tuple[int, int]]:
        return [(fan, author) for author in seed.PULL_AUTHORS for fan in seed.readers_of(author)]

    def _present(self) -> int:
        redis = seed.app_redis()
        return sum(bool(redis.sismember(f"pull_follow:{fan}", author)) for fan, author in self._pairs())

    def inject(self, traffic: Traffic) -> None:
        redis = seed.app_redis()
        for fan, author in self._pairs():
            redis.srem(f"pull_follow:{fan}", author)

    def verify_injected(self) -> dict[str, Any]:
        return self._expect(0)

    def recover(self) -> None:
        redis = seed.app_redis()
        for fan, author in self._pairs():
            redis.sadd(f"pull_follow:{fan}", author)

    def verify_recovered(self) -> dict[str, Any]:
        return self._expect(len(self._pairs()))

    def _expect(self, wanted: int) -> dict[str, Any]:
        if (present := self._present()) != wanted:
            raise NotConfirmed(f"{present} relations are there, expected {wanted}")
        return {"relations_present": present, "of": len(self._pairs())}

    def signature(self, baseline: Stage, symptom: Stage) -> dict[str, bool]:
        return {
            "videos_reach_the_outbox": symptom.undelivered == 0,
            "consumer_is_not_slower_than_before": symptom.min_members > 0
            and symptom.consume_rate >= 0.8 * baseline.consume_rate,
        }


def wait_for_members(wanted: int, timeout: float = 60) -> int:
    source = Probe()
    deadline = time.monotonic() + timeout
    while (members := source.reading().members) != wanted:
        if time.monotonic() > deadline:
            raise NotConfirmed(f"the fan-out group has {members} members, expected {wanted}")
        time.sleep(0.5)
    return members


def produce_rate(seconds: float) -> float:
    source = Probe()
    first = source.reading()
    time.sleep(seconds)
    last = source.reading()
    return (last.produced - first.produced) / (last.at - first.at)
