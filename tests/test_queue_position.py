"""Where one event is in the queue, worked out from offsets alone. "Nobody can tell" is an answer too."""

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError
from scenes import Make, at, fan_out, follow_seen, followed, reading, scene

from eval import reference
from eval.oracle import judge
from eval.runner import run
from lab.recorder import event_questions
from rootcause.contracts.base import Budget
from rootcause.contracts.incident import Subject
from rootcause.diagnosis.engine import diagnose
from rootcause.tools import models as m
from rootcause.tools.partitions import murmur2, partition_of
from rootcause.tools.toolbox import Observation

NOW = datetime(2026, 12, 23, tzinfo=UTC)


@pytest.mark.parametrize(
    ("data", "expected"),
    [  # org.apache.kafka.common.utils.UtilsTest.testMurmur2
        ("21", -973932308),
        ("foobar", -790332482),
        ("a-little-bit-long-string", -985981536),
        ("a-little-bit-longer-string", -1486304829),
        ("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
        ("abc", 479470107),
    ],
)
def test_keys_go_where_java_sends_them(data: str, expected: int) -> None:
    assert murmur2(data.encode()) == expected % 2**32
    assert partition_of(data, 6) == (expected & 0x7FFFFFFF) % 6


def state(start: int, end: int, committed: int | None, first: int, later: int) -> m.GroupState:
    other = m.PartitionOffset(partition=0, start=0, end=900, committed=0)  # its backlog says nothing here
    own = m.PartitionOffset(partition=1, start=start, end=end, committed=committed)
    event = m.EventSpan(partition=1, first=first, later=later)
    return m.GroupState(state="STABLE", members=1, partitions=[other, own], event=event)


@pytest.mark.parametrize(
    ("offsets", "waits"),
    [
        ((0, 100, 50, 50, 60), True),
        ((0, 100, None, 50, 60), True),  # never committed: it starts with the oldest message
        ((0, 100, 55, 50, 60), None),  # past some of the messages it may be
        ((0, 100, 60, 50, 60), False),
        ((0, 100, 100, 50, 100), False),
        ((0, 100, 40, 50, 50), None),  # nothing was sent in that time, so it may come later
        ((0, 0, None, 0, 0), False),  # nothing in the queue at all
        ((30, 100, 30, 30, 60), None),  # older messages have expired, and it may be one of them
        ((30, 30, None, 30, 30), None),
        ((30, 100, 60, 50, 60), False),
    ],
)
def test_an_event_waits_has_gone_or_cannot_be_placed(offsets: Any, waits: bool | None) -> None:
    assert state(*offsets).event_waits is waits


def test_a_group_that_nobody_asked_about_an_event_knows_nothing() -> None:
    assert m.GroupState(state="STABLE", members=1, partitions=[]).event_waits is None


@pytest.mark.parametrize(
    "args",
    [
        {"group": "streamhub-feed-fanout", "video_id": "3"},  # when?
        {"group": "streamhub-feed-fanout", "since": NOW},  # which?
        {"group": "streamhub-feed-fanout", "viewer_id": "1", "since": NOW},  # not what it is keyed by
        {"group": "streamhub-feed-follow", "viewer_id": "1", "video_id": "3", "since": NOW},
        {"group": "streamhub-feed-follow", "viewer_id": "1", "since": NOW},  # of whom?
        {"group": "streamhub-like-write-behind", "video_id": "3", "since": NOW},
    ],
)
def test_an_event_needs_its_own_key_and_a_time(args: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        m.GroupArgs.model_validate(args)


def test_the_recorder_asks_with_the_latest_times_it_read() -> None:
    subject = Subject(viewer_id="1", author_id="2", video_id="3")
    assert event_questions(subject, []) == []
    seen = [r for r in scene("pull_relation_gap") if r.tool == "get_video_state"]
    seen += [followed(since=10), followed(since=20)]
    published, follow = event_questions(subject, seen)
    assert published[1]["video_id"] == "3" and follow[1]["author_id"] == "2"
    assert follow[1]["since"] == at(20).isoformat()


def test_a_follow_that_came_through_while_we_looked_is_no_fault(make: Make) -> None:
    """The set was read before the queue. What it says now is what counts."""

    def strategy(incident: Any, box: Any) -> Any:
        replayed, asked = box._backend.run, []

        def later(tool: str, args: Any, timeout: float) -> Observation:
            found = replayed(tool, args, timeout)
            if tool != "check_pull_follow":
                return found
            asked.append(tool)
            data = found.data.model_copy(update={"present": len(asked) > 1})
            return Observation(data, found.observed_at, found.available_at, found.complete)

        box._backend.run = later
        report = diagnose(incident, box)
        assert len(asked) == 2
        return report

    assert run(strategy, make("pull_relation_gap")).report.verdict == "normal"


def test_an_answer_in_the_inbox_is_found_before_the_queue_is_asked(make: Make) -> None:
    """Pushed before its author was upgraded. Six queries are enough to see it."""
    readings = [r for r in scene("pull_relation_gap") if r.tool != "check_inbox_membership"]
    there = {"size": 1, "published_at": None, "present": True}
    readings.append(reading("check_inbox_membership", {"viewer_id": "1", "video_id": "3"}, 60, there))
    budget = Budget(calls=6, heavy_calls=0, tokens=0, wall_ms=9000)
    result = run(lambda i, box: diagnose(i, box), make("pull_relation_gap", readings, budget=budget))
    assert result.report.verdict == "normal"
    assert "kafka_group_describe" not in {call.tool for call in result.calls}


def test_the_scoring_rejects_a_video_that_has_left_the_queue(make: Make) -> None:
    for scenario, members in (("missing_index", 1), ("publish_surge", 1), ("worker_down", 0)):
        kept = [r for r in scene(scenario) if r.tool != "kafka_group_describe"]
        sample = make(scenario, [*kept, *fan_out(members, 60, 10, 20)])
        assert not judge(sample, run(reference.right(sample), sample)).correct, scenario
    for stuck in (followed(unsent=1), follow_seen(lag=90)):
        kept = [r for r in scene("pull_relation_gap") if (r.tool, r.args) != (stuck.tool, stuck.args)]
        sample = make("pull_relation_gap", [*kept, stuck])
        assert not judge(sample, run(reference.right(sample), sample)).correct


@pytest.mark.parametrize(
    "change", [{"status": "DELETED"}, {"deleted_at": at(50).isoformat()}, {"dispatch_pending": True}]
)
@pytest.mark.parametrize("scenario", ["missing_index", "publish_surge", "worker_down"])
def test_a_video_that_is_gone_or_was_never_sent_does_not_wait(
    make: Make, scenario: str, change: dict[str, Any]
) -> None:
    readings = [
        r.model_copy(update={"data": r.data | change}) if r.tool == "get_video_state" else r
        for r in scene(scenario)
    ]
    sample = make(scenario, readings)
    assert not judge(sample, run(reference.right(sample), sample)).correct
    assert not run(lambda i, box: diagnose(i, box), sample).report.root_causes


@pytest.mark.parametrize("early", ["check_pull_follow", "check_follow_relation"])
def test_what_was_read_in_the_wrong_order_proves_nothing(make: Make, early: str) -> None:
    """The follow may have come through after the look at the set, or have been taken back before it."""
    old = [
        r.model_copy(update={"observed_at": at(58), "available_at": at(58)}) if r.tool == early else r
        for r in scene("pull_relation_gap")
    ]
    sample = make("pull_relation_gap", old)
    assert not judge(sample, run(reference.right(sample), sample)).correct
    assert run(lambda i, box: diagnose(i, box), sample).report.verdict == "unknown"


def test_the_span_covers_the_first_time_streamhub_sends_again() -> None:
    assert timedelta(seconds=60 + 30 + 15) <= m.EVENT_SPAN
