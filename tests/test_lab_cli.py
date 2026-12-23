"""The command against a running system with a real fault: python -m lab up, then pytest -m lab."""

import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from lab import experiment, faults, seed
from lab.config import AGENT_ENV, KAFKA_BOOTSTRAP, ROOT
from lab.probe import LIKE_GROUP, TOPIC
from lab.traffic import LikeTraffic, Traffic
from rootcause.diagnosis.engine import STRATEGIES

pytestmark = pytest.mark.lab

COMMAND = [sys.executable, "-m", "rootcause"]


@pytest.fixture
def watched(tmp_path: Path) -> Iterator[dict[str, str]]:
    """What an operator exports, with ``watch`` running next to it."""
    file = tmp_path / "history.jsonl"
    environment = os.environ | AGENT_ENV | {"ROOTCAUSE_STATEMENT_HISTORY": str(file)}
    process = subprocess.Popen([*COMMAND, "watch"], cwd=ROOT, env=environment)
    try:
        yield environment
    finally:
        process.terminate()
        process.wait(10)


def diagnoses(
    symptom: str, asked: dict[str, str], since: float, environment: dict[str, str]
) -> dict[str, Any]:
    """The same complaint for every strategy, at the same time: they only read."""
    began = datetime.fromtimestamp(since, UTC).isoformat()
    ids = [part for name, value in asked.items() for part in (f"--{name}", value)]
    command = [*COMMAND, "diagnose", symptom, *ids, "--since", began, "--baseline", "30s", "--json"]
    running = {
        name: subprocess.Popen(
            [*command, "--strategy", name], cwd=ROOT, env=environment, stdout=subprocess.PIPE, text=True
        )
        for name in STRATEGIES
    }
    printed = {name: process.communicate(timeout=60)[0] for name, process in running.items()}
    assert all(process.returncode == 0 for process in running.values())
    return {name: json.loads(text)["report"] for name, text in printed.items()}


def assert_all_found(reports: dict[str, Any], cause: str) -> None:
    for name, report in reports.items():
        print(name, report["verdict"], report["cost"], report["unknowns"])  # shown with -s, or on failure
    found = {
        name: [(claim["type"], claim["confidence"]) for claim in report["root_causes"]]
        for name, report in reports.items()
    }
    assert found == {name: [(cause, "high")] for name in STRATEGIES}


def late(traffic: Traffic, since: float) -> dict[str, str]:
    asked = experiment.subject(experiment.candidates(traffic, since)[-1])
    return {"viewer": asked.viewer_id, "author": asked.author_id, "video": asked.video_id}


def test_a_missing_index_is_found_while_it_is_missing(watched: dict[str, str]) -> None:
    fault = faults.MissingIndex()
    with Traffic("PUSH", 5, 10) as traffic:
        time.sleep(65)  # a baseline of 30 seconds, and what the rates at its start look back on
        healthy = diagnoses("feed_missing", late(traffic, 0), time.time() - 30, watched)
        assert {report["verdict"] for report in healthy.values()} == {"normal"}
        since = time.time()
        try:
            fault.inject(traffic)
            fault.verify_injected()
            time.sleep(60)
            reports = diagnoses("feed_missing", late(traffic, since), since, watched)
        finally:
            with experiment.uninterrupted():
                fault.recover()
                fault.verify_recovered()
    experiment.wait_for_backlog()
    assert_all_found(reports, "mysql.missing_index")


def dead_letters() -> int:
    topic = f"{TOPIC}.DLQ"
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    partitions = [TopicPartition(topic, p) for p in admin.list_topics(timeout=5).topics[topic].partitions]
    ends = admin.list_offsets({p: OffsetSpec.latest() for p in partitions})
    return sum(end.result().offset for end in ends.values())


def test_a_video_that_was_dead_lettered_is_not_blamed_on_the_worker(watched: dict[str, str]) -> None:
    """It left the queue before the worker stopped. That the others wait for the worker is still true."""
    video, author, fan = 999_001, seed.PUSH_AUTHORS[0], max(seed.fans_of(seed.PUSH_AUTHORS[0]))
    fault = faults.WorkerDown()
    seed.remove(video)  # of an earlier run that was killed
    with Traffic("PUSH", 5, 10) as traffic:
        time.sleep(65)
        before = dead_letters()
        try:
            since = seed.publish_garbage(video, author).timestamp()
            deadline = time.monotonic() + 15
            while dead_letters() == before:
                assert time.monotonic() < deadline, "the worker did not give the event up"
                time.sleep(0.2)
            fault.inject(traffic)
            fault.verify_injected()
            time.sleep(40)
            lost = {"viewer": str(fan), "author": str(author), "video": str(video)}
            reports = diagnoses("feed_missing", lost, since, watched)
            others = diagnoses("feed_missing", late(traffic, since), since, watched)
        finally:
            with experiment.uninterrupted():
                fault.recover()
                fault.verify_recovered()
                seed.remove(video)
    experiment.wait_for_backlog()
    assert_all_found(others, "kafka.consumer_down")
    for name, report in reports.items():
        print(name, report["verdict"], report["cost"], report["unknown_reason"], report["ruled_out"])
        assert report["verdict"] == "unknown" and not report["root_causes"], name


def test_likes_that_nobody_stores_are_found(watched: dict[str, str]) -> None:
    fault = faults.WorkerDown(LIKE_GROUP)
    with LikeTraffic(2, 10) as traffic:
        time.sleep(35)
        since = time.time()
        try:
            fault.inject(traffic)
            fault.verify_injected()
            time.sleep(40)
            like = next(p for p in list(traffic.publications) if p.tracked and p.accepted_at and p.at > since)
            asked = {"viewer": str(like.fan), "video": like.video}
            reports = diagnoses("like_gap", asked, since, watched)
        finally:
            with experiment.uninterrupted():
                fault.recover()
                fault.verify_recovered()
    experiment.wait_for_backlog(LIKE_GROUP)
    assert_all_found(reports, "kafka.consumer_down")
