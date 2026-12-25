"""Against the running lab: python -m lab up, then pytest -m lab."""

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pymysql
import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from mcp import Client as McpClient
from mcp.client.stdio import StdioServerParameters
from redis import Redis
from redis.backoff import NoBackoff
from redis.cluster import RedisCluster
from redis.exceptions import AuthenticationError, NoPermissionError
from redis.retry import Retry

from lab import __main__ as control
from lab import experiment, faults, normal, probe, seed, services
from lab.__main__ import compose
from lab.config import AGENT_DB, AGENT_ENV, KAFKA_BOOTSTRAP, LOGS, MYSQL_PORT, PROJECT, REDIS_PORTS, ROOT
from lab.faults import LikeDispatchPending
from lab.probe import LIKE_GROUP
from lab.recorder import STRETCHES, snapshot_dir
from lab.traffic import Client
from rootcause.api import hashed
from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import Budget, ErrorCode, TimeWindow, ToolResult
from rootcause.contracts.incident import Scope
from rootcause.diagnosis.facts import PAGE
from rootcause.tools import snapshot
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.errors import ToolFailure
from rootcause.tools.live import LiveBackend, promql
from rootcause.tools.registry import TOOLS
from rootcause.tools.replay import ReplayBackend
from rootcause.tools.toolbox import Toolbox

pytestmark = pytest.mark.lab

VIEWER, STRANGER = str(seed.VIEWER), str(seed.STRANGER)
PUSH_AUTHOR, PULL_AUTHOR = str(seed.PUSH_AUTHOR), str(seed.PULL_AUTHOR)
PUSH_VIDEO, PULL_VIDEO = str(seed.PUSH_VIDEO), str(seed.PULL_VIDEO)
GROUP = "streamhub-feed-fanout"
FOLLOWER_PAGE = "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ?"


def settings(**changes: Any) -> ReadOnlySettings:
    values = {key.removeprefix("ROOTCAUSE_").lower(): value for key, value in AGENT_ENV.items()}
    return ReadOnlySettings(**(values | changes))


def toolbox(config: ReadOnlySettings, wall_ms: int = 120_000, video: str = "999") -> Toolbox:
    now = datetime.now(UTC)
    scope = Scope(
        scope_ref="lab",
        environment="lab",
        viewer_ids={VIEWER, STRANGER, *map(str, seed.READERS[:2])},
        author_ids={PUSH_AUTHOR, PULL_AUTHOR},
        video_ids={PUSH_VIDEO, PULL_VIDEO, video},
    )
    return Toolbox(
        run_id="lab",
        scope=scope,
        window=TimeWindow(start=now - timedelta(minutes=5), end=now + timedelta(seconds=60)),
        baseline=TimeWindow(start=now - timedelta(minutes=15), end=now - timedelta(minutes=5)),
        budget=BudgetMeter(Budget(calls=99, heavy_calls=9, tokens=0, wall_ms=wall_ms)),
        backend=LiveBackend(config),
    )


@pytest.fixture
def box() -> Toolbox:
    return toolbox(settings())


def data(result: ToolResult[Any]) -> Any:
    assert result.ok, result.error
    return result.data


# ---- the identities cannot write ----


@pytest.fixture
def mysql() -> Iterator[pymysql.cursors.Cursor]:
    account = {"user": AGENT_ENV["ROOTCAUSE_MYSQL_USER"], "password": AGENT_ENV["ROOTCAUSE_MYSQL_PASSWORD"]}
    # No read-only session here: the account alone has to refuse.
    connection = pymysql.connect(
        host="127.0.0.1", port=MYSQL_PORT, database="streamhub", autocommit=True, **account
    )
    with connection, connection.cursor() as cursor:
        yield cursor


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO user_follow (follower_id, followee_id) VALUES (1, 2)",
        "UPDATE video_info SET status = 'DELETED'",
        "DELETE FROM user_stat",
        "TRUNCATE TABLE user_follow",
        "DROP INDEX idx_followers ON user_follow",
        "CREATE TABLE t (id INT)",
        "SET GLOBAL max_connections = 1",
        "TRUNCATE TABLE performance_schema.events_statements_summary_by_digest",
        "SELECT title FROM video_info",
        "SELECT query_sample_text FROM performance_schema.events_statements_summary_by_digest",
        "SELECT * FROM auth_account",
        "SELECT event_id FROM interaction_like_compensation",
        "SELECT user_id FROM interaction_like_compensation",
        "SELECT delta FROM interaction_like_compensation",
        "SELECT payload FROM user_event_outbox",
        "SELECT partition_key FROM user_event_outbox",
        "DELETE FROM interaction_like_record",
    ],
)
def test_mysql_account_refuses(mysql: pymysql.cursors.Cursor, statement: str) -> None:
    with pytest.raises(pymysql.MySQLError) as refusal:
        mysql.execute(statement)
    assert refusal.value.args[0] in (1044, 1142, 1143, 1227)  # access denied, not a syntax error


@pytest.mark.parametrize(
    "command",
    [
        ("ZADD", f"inbox:{VIEWER}", "1", "9"),
        ("ZREM", f"outbox:{PULL_AUTHOR}", PULL_VIDEO),
        ("SREM", f"pull_follow:{VIEWER}", PULL_AUTHOR),
        ("SET", f"fanout_mode:{PUSH_AUTHOR}", "PULL"),
        ("DEL", f"inbox:{VIEWER}"),
        ("GET", "refresh:token"),
        ("SMEMBERS", f"pull_follow:{VIEWER}"),
        ("SMEMBERS", "like:{1:0}"),
        ("SADD", "like:{1:0}", "1"),
        ("KEYS", "*"),
        ("CONFIG", "GET", "*"),
        ("FLUSHALL",),
        ("EVAL", "return 1", "0"),
    ],
)
def test_redis_account_refuses(command: tuple[str, ...]) -> None:
    client = RedisCluster(
        host="127.0.0.1",
        port=int(AGENT_ENV["ROOTCAUSE_REDIS_PORT"]),
        username=AGENT_ENV["ROOTCAUSE_REDIS_USER"],
        password=AGENT_ENV["ROOTCAUSE_REDIS_PASSWORD"],
    )
    with pytest.raises(NoPermissionError):
        client.execute_command(*command)


@pytest.mark.parametrize("port", REDIS_PORTS)
def test_redis_gives_anonymous_clients_nothing(port: int) -> None:
    with pytest.raises(AuthenticationError):
        Redis(host="127.0.0.1", port=port, retry=Retry(NoBackoff(), 0)).execute_command("GET", "x")


def test_describing_a_group_does_not_create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    before = set(admin.list_topics(timeout=5).topics)
    admin.list_topics("rootx.no-such-topic", timeout=5)  # the call that would create it
    data(toolbox(settings()).call("kafka_group_describe", {"group": GROUP}))
    assert set(admin.list_topics(timeout=5).topics) == before


# ---- what the tools see ----


def test_push_path(box: Toolbox) -> None:
    assert data(box.call("get_video_state", {"video_id": PUSH_VIDEO})).status == "PUBLISHED"
    assert not data(box.call("get_video_state", {"video_id": "999"})).exists
    relation = {"author_id": PUSH_AUTHOR}
    follows = data(box.call("check_follow_relation", {"viewer_id": VIEWER, **relation}))
    assert follows.following and follows.events_unsent == 0
    assert not data(box.call("check_follow_relation", {"viewer_id": STRANGER, **relation})).following
    # PUSH is only cached for a while after a fan-out, so cause one. Its result is already there.
    published = data(box.call("get_video_state", {"video_id": PUSH_VIDEO})).published_at
    seed.publish(seed.PUSH_VIDEO, seed.PUSH_AUTHOR, published)
    deadline = time.monotonic() + 15
    while (mode := data(box.call("get_fanout_mode", relation))).cached_mode is None:
        assert time.monotonic() < deadline, "the worker did not cache the mode"
        time.sleep(0.5)
    assert (mode.stored_mode, mode.cached_mode, mode.upgrade_requested) == ("PUSH", "PUSH", False)
    inbox = data(box.call("check_inbox_membership", {"viewer_id": VIEWER, "video_id": PUSH_VIDEO}))
    video = data(box.call("get_video_state", {"video_id": PUSH_VIDEO}))
    assert inbox.present and inbox.published_at == video.published_at
    assert not data(
        box.call("check_inbox_membership", {"viewer_id": STRANGER, "video_id": PUSH_VIDEO})
    ).present


def test_pull_path(box: Toolbox) -> None:
    assert data(box.call("get_fanout_mode", {"author_id": PULL_AUTHOR})).stored_mode == "PULL"
    assert not data(box.call("check_inbox_membership", {"viewer_id": VIEWER, "video_id": PULL_VIDEO})).present
    assert data(
        box.call("check_outbox_membership", {"author_id": PULL_AUTHOR, "video_id": PULL_VIDEO})
    ).present
    assert data(box.call("check_pull_follow", {"viewer_id": VIEWER, "author_id": PULL_AUTHOR})).present
    assert not data(box.call("check_pull_follow", {"viewer_id": STRANGER, "author_id": PULL_AUTHOR})).present


def test_consumer_group_and_metrics(box: Toolbox) -> None:
    group = data(box.call("kafka_group_describe", {"group": GROUP}))
    assert (group.state, group.members, group.lag, len(group.partitions)) == ("STABLE", 1, 0, 6)
    now = datetime.now(UTC)
    window = {"start": (now - timedelta(minutes=2)).isoformat(), "end": now.isoformat()}
    for metric, target in [
        ("produce_rate", "video.published"),
        ("consume_rate", GROUP),
        ("group_lag", GROUP),
        ("group_members", GROUP),
        ("service_up", "streamhub-worker"),
    ]:
        args = {"metric": metric, "target": target, "window": window}
        assert data(box.call("prom_query_range", args)).samples, metric


def test_only_the_unsent_events_of_the_pair_are_counted() -> None:
    """Of people who do not exist, and not due for a day, so StreamHub leaves the row alone."""
    fan, author = "999001", "999002"
    try:
        with seed.app_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO user_event_outbox (topic, partition_key, event_type, payload, retry_at)"
                " VALUES ('user.follow', %s, 'lab', JSON_OBJECT('followeeId', CAST(%s AS UNSIGNED)),"
                " NOW(3) + INTERVAL 1 DAY)",
                (fan, author),
            )
            connection.commit()
        for followed, unsent in ((author, 1), ("999003", 0)):
            pair = TOOLS["check_follow_relation"].args(viewer_id=fan, author_id=followed)
            found = LiveBackend(settings()).run("check_follow_relation", pair, 5).data
            assert not found.following and found.events_unsent == unsent
    finally:
        with seed.app_connection() as connection, connection.cursor() as cursor:
            cursor.execute("DELETE FROM user_event_outbox WHERE partition_key = %s", (fan,))
            connection.commit()


def test_an_event_is_where_the_group_looks_for_it() -> None:
    """The messages themselves, which the agent does not read, against the span that it works out."""
    author = seed.PUSH_AUTHORS[0]
    client = Client([author])
    videos = [client.publish(author) for _ in range(12)]
    client.close()
    deadline = time.monotonic() + 20
    seen = {}
    for video in videos:
        box = toolbox(settings(), video=video)
        while (state := data(box.call("get_video_state", {"video_id": video}))).published_at is None:
            assert time.monotonic() < deadline
            time.sleep(0.2)
        about = {"group": GROUP, "video_id": video, "since": state.published_at.isoformat()}
        while (group := data(box.call("kafka_group_describe", about))).event_waits is not False:
            assert time.monotonic() < deadline
            time.sleep(0.2)
        seen[video] = group.event

    found = {}
    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "rootx-test"})  # commits nothing
    try:
        for number in {event.partition for event in seen.values()}:
            partition = TopicPartition("video.published", number)
            end = consumer.get_watermark_offsets(partition, timeout=5)[1]
            consumer.assign([TopicPartition("video.published", number, max(0, end - 200))])
            offset = -1
            while offset < end - 1:
                message = consumer.poll(5)
                assert message and not message.error()
                offset = message.offset()
                found[message.key().decode()] = (number, offset)
    finally:
        consumer.close()
    assert len({event.partition for event in seen.values()}) > 1
    for video, event in seen.items():
        partition, offset = found[video]
        assert partition == event.partition and event.first <= offset
        assert offset < event.later


def test_rates_match_the_traffic(box: Toolbox) -> None:
    """Publishes one video again 30 times: the fan-out is idempotent, so the seed data stays the same."""
    while faults.produce_rate(seconds=30):  # an experiment may just have ended
        pass
    published = data(box.call("get_video_state", {"video_id": PUSH_VIDEO})).published_at
    for _ in range(30):
        seed.publish(seed.PUSH_VIDEO, seed.PUSH_AUTHOR, published)
    time.sleep(12)  # two scrapes
    now = datetime.now(UTC)
    window = {"start": (now - timedelta(seconds=10)).isoformat(), "end": now.isoformat()}
    for metric, target in [("produce_rate", "video.published"), ("consume_rate", GROUP)]:
        args = {"metric": metric, "target": target, "window": window, "step_seconds": 5}
        rate = data(box.call("prom_query_range", args)).samples[-1].value
        assert 0.8 <= rate <= 1.6, (metric, rate)  # 30 messages in a 30 s range, with extrapolation


def test_sampled_literals_do_not_leave_mysql(mysql: pymysql.cursors.Cursor) -> None:
    with seed.app_connection() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT id FROM video_info WHERE title = 'secret-literal' AND id > 424242")
    mysql.execute(
        "SELECT digest FROM performance_schema.events_statements_summary_by_digest"
        " WHERE schema_name = 'streamhub' AND"
        " digest_text LIKE 'SELECT `id` FROM `video_info` WHERE `title`%'"
    )
    digest = mysql.fetchone()[0]
    for version in (1, 2):  # the caller cannot switch to the format that repeats the statement
        mysql.execute("SET SESSION explain_json_format_version = %s", (version,))
        mysql.execute("CALL rootcause.explain_digest(%s)", (digest,))
        plan = mysql.fetchone()[0]
        assert "video_info" in plan and "condition" in plan
        assert "secret-literal" not in plan and "424242" not in plan


def test_a_failed_explain_leaves_nothing_behind(box: Toolbox, mysql: pymysql.cursors.Cursor) -> None:
    with seed.app_connection() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE TABLE IF NOT EXISTS rootx_gone (name VARCHAR(20))")
        cursor.execute("SELECT name FROM rootx_gone WHERE name = 'secret-literal'")
        cursor.execute("DROP TABLE rootx_gone")
    mysql.execute(
        "SELECT digest FROM performance_schema.events_statements_summary_by_digest"
        " WHERE digest_text LIKE 'SELECT%`rootx_gone`%'"
    )
    digest = mysql.fetchone()[0]
    with pytest.raises(pymysql.MySQLError) as refusal:
        mysql.execute("CALL rootcause.explain_digest(%s)", (digest,))
    assert refusal.value.args == (1644, "the sample cannot be explained")
    mysql.execute("SELECT @rootcause_sql, @rootcause_plan")
    assert mysql.fetchone() == (None, None)
    with pytest.raises(pymysql.MySQLError):
        mysql.execute("EXECUTE rootcause_statement")
    assert box.call("mysql_explain", {"digest_id": digest}).error.code is ErrorCode.QUERY_REJECTED


def test_metric_formulas_on_known_series() -> None:
    """Runs the real expressions in promtool against hand-written offsets, one sample every 5 s."""
    end, oldest = "kafka_topic_partition_current_offset", "kafka_topic_partition_oldest_offset"
    committed = "kafka_consumergroup_current_offset"
    topic, group = 'topic="video.published"', f'consumergroup="{GROUP}"'
    steady = {
        f'{end}{{{topic},partition="0"}}': "0+10x12",
        f'{end}{{{topic},partition="1"}}': "100x12",
        f'{oldest}{{{topic},partition="0"}}': "0x12",
        f'{oldest}{{{topic},partition="1"}}': "80x12",
        f'{committed}{{{group},{topic},partition="0"}}': "0+5x12",
        f'{committed}{{{group},{topic},partition="1"}}': "-1x12",
    }
    back = steady | {f'{committed}{{{group},{topic},partition="0"}}': "100x8 80 85 90 95"}
    unread = {name: values for name, values in steady.items() if not name.startswith(committed)}
    partly = unread | {f'{committed}{{{group},{topic},partition="0"}}': "0+5x12"}
    # The step back is between second 26 and 31, half outside the 30 s before second 57.
    points = " _x4 ".join(map(str, (100, 80, 81, 82, 83, 84, 85)))
    shifted = {f'{committed}{{{group},{topic},partition="0"}}': f"_x26 {points}"}
    cases = [
        (steady, "produce_rate", "video.published", 2.0),
        (steady, "consume_rate", GROUP, 1.0),
        (steady, "group_lag", GROUP, 75.0),  # 110 - 55, and the 20 messages still in partition 1
        (back, "consume_rate", GROUP, None),
        (shifted, "consume_rate", GROUP, None),
        (unread, "group_lag", GROUP, None),
        (partly, "group_lag", GROUP, None),
    ]
    tests = [
        {
            "interval": "1s" if series is shifted else "5s",
            "input_series": [{"series": name, "values": values} for name, values in series.items()],
            "promql_expr_test": [
                {
                    "expr": promql(metric, target),
                    "eval_time": "57s" if series is shifted else "55s",
                    "exp_samples": [] if value is None else [{"labels": "{}", "value": value}],
                }
            ],
        }
        for series, metric, target, value in cases
    ]
    rules = {"evaluation_interval": "1s", "tests": tests}  # the default of 1m would load samples too late
    script = "cat > /tmp/rootx.yml && promtool test rules /tmp/rootx.yml"
    command = ["docker", "exec", "-i", f"{PROJECT}-prometheus-1", "sh", "-c", script]
    result = subprocess.run(command, input=json.dumps(rules), capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_only_selects_are_explained(box: Toolbox, mysql: pymysql.cursors.Cursor) -> None:
    mysql.execute(
        "SELECT digest FROM performance_schema.events_statements_summary_by_digest"
        " WHERE schema_name = 'streamhub' AND digest_text LIKE 'INSERT INTO `user_follow`%'"
    )
    result = box.call("mysql_explain", {"digest_id": mysql.fetchone()[0]})
    assert result.error.code is ErrorCode.QUERY_REJECTED
    assert box.call("mysql_explain", {"digest_id": "0" * 64}).error.code is ErrorCode.UNKNOWN_TARGET


def follower_page_plan(box: Toolbox, mysql: pymysql.cursors.Cursor) -> Any:
    mysql.execute(
        "SELECT digest FROM performance_schema.events_statements_summary_by_digest"
        " WHERE schema_name = 'streamhub' AND digest_text LIKE %s ORDER BY count_star DESC LIMIT 1",
        (f"{FOLLOWER_PAGE}%",),
    )
    return data(box.call("mysql_explain", {"digest_id": mysql.fetchone()[0]})).accesses[0]


def test_missing_index_is_visible_in_the_plan_and_the_index_list(
    box: Toolbox, mysql: pymysql.cursors.Cursor
) -> None:
    assert data(box.call("mysql_table_indexes", {"table": "user_follow"})).missing == []
    root = pymysql.connect(
        host="127.0.0.1", port=MYSQL_PORT, user="root", password="root", database="streamhub"
    )
    with root, root.cursor() as cursor:
        # MySQL only knows it if something was fanned out since it started.
        page = " AND follower_id > 0 ORDER BY follower_id LIMIT 500"
        cursor.execute(f"SELECT follower_id FROM user_follow WHERE followee_id = 2000{page}")
        assert follower_page_plan(box, mysql).key == "idx_followers"
        cursor.execute("ALTER TABLE user_follow DROP INDEX idx_followers")
        try:
            assert follower_page_plan(box, mysql).key == "PRIMARY"
            indexes = box.call("mysql_table_indexes", {"table": "user_follow"})
        finally:
            cursor.execute("ALTER TABLE user_follow ADD INDEX idx_followers (followee_id, follower_id)")
    assert data(indexes).missing == ["idx_followers"]
    assert box.evidence[indexes.evidence_ids[0]].anomalous
    assert PAGE.lacks(data(indexes).indexes)


def test_a_renamed_index_still_serves_the_follower_page(box: Toolbox, mysql: pymysql.cursors.Cursor) -> None:
    root = pymysql.connect(
        host="127.0.0.1", port=MYSQL_PORT, user="root", password="root", database="streamhub"
    )
    with root, root.cursor() as cursor:
        page = " AND follower_id > 0 ORDER BY follower_id LIMIT 500"
        cursor.execute(f"SELECT follower_id FROM user_follow WHERE followee_id = 2000{page}")
        cursor.execute("ALTER TABLE user_follow RENAME INDEX idx_followers TO idx_renamed")
        try:
            assert follower_page_plan(box, mysql).key == "idx_renamed"
            indexes = data(box.call("mysql_table_indexes", {"table": "user_follow"}))
        finally:
            cursor.execute("ALTER TABLE user_follow RENAME INDEX idx_renamed TO idx_followers")
    assert indexes.missing == ["idx_followers"] and PAGE.lacks(indexes.indexes) is False


# ---- experiments ----


def test_the_change_log_is_readable_and_nothing_more(mysql: pymysql.cursors.Cursor) -> None:
    mysql.execute("SELECT changed_at, service, kind, summary FROM rootcause.change_log")
    for statement in ("DELETE FROM rootcause.change_log", "UPDATE rootcause.change_log SET summary = ''"):
        with pytest.raises(pymysql.MySQLError) as refusal:
            mysql.execute(statement)
        assert refusal.value.args[0] == 1142


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGKILL])
def test_a_stopped_experiment_leaves_no_fault_behind(number: signal.Signals) -> None:
    """SIGTERM is cleaned up by the run itself, SIGKILL by the next command."""
    command = [sys.executable, "-m", "lab", "experiment", "missing_index", "baseline=5", "hold=60"]
    process = subprocess.Popen(command, cwd=ROOT)
    try:
        deadline = time.monotonic() + 60
        while probe.missing_indexes() != ["idx_followers"]:
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.2)
        time.sleep(1)
        process.send_signal(number)
        assert process.wait(30) != 0
        assert probe.missing_indexes() == (["idx_followers"] if number is signal.SIGKILL else [])
        subprocess.run([sys.executable, "-m", "lab", "seed"], cwd=ROOT, check=True)
        assert probe.missing_indexes() == []
        assert not experiment.active_file().exists() and not experiment.quarantine_file().exists()
    finally:
        process.kill()


def test_a_recovered_worker_can_be_stopped_again() -> None:
    fault = faults.WorkerDown()
    for _ in range(2):  # the second round stops the worker that the first recovery started
        services.stop("worker")
        fault.verify_injected()
        with experiment.uninterrupted():
            fault.recover()
            fault.verify_recovered()


def test_two_faults_are_undone_together() -> None:
    fault = faults.IndexThenWorker()
    try:
        fault.inject(None)
        fault.verify_injected()
        time.sleep(3)
        fault.add(probe.Probe(), lambda: None)
    finally:
        with experiment.uninterrupted():
            fault.recover()
            fault.recover()  # as after a crash in the middle of it
            assert fault.verify_recovered()


def test_a_lost_pull_relation_is_put_back() -> None:
    fault = faults.PullRelationGap()
    try:
        fault.inject(None)
        assert fault.verify_injected()["relations_present"] == 0
    finally:
        fault.recover()
    assert fault.verify_recovered()["relations_present"] > 0


def test_a_like_that_kafka_refuses_waits_and_arrives_later() -> None:
    """Also what the two like tools answer before, during and after it."""
    assert not experiment.active_file().exists()  # an earlier fault; its journal would be overwritten
    author, (early, late) = seed.PULL_AUTHORS[0], seed.READERS[:2]
    client = Client([author, early, late])
    video = client.publish(author)
    box = toolbox(settings(), video=video)

    def likes(user: int) -> Any:
        return data(box.call("get_like_consistency", {"video_id": video, "viewer_id": str(user)}))

    def waiting(user: int = late) -> Any:
        return data(box.call("get_compensation_status", {"video_id": video, "viewer_id": str(user)}))

    def wait_until_stored(user: int, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while not likes(user).viewer_stored:
            assert time.monotonic() < deadline
            time.sleep(0.5)

    assert likes(early).counter is None and waiting().pending == 0
    client.like(early, video)
    wait_until_stored(early, 15)
    seen = likes(early)
    assert (seen.cached, seen.stored_in_loaded, seen.stored, seen.counter) == (1, 1, 1, 1)
    assert seen.viewer_cached and seen.loaded_shards >= 1

    fault = LikeDispatchPending()
    params = experiment.Params.parse(["path=likes"])
    experiment.Run("like_dispatch_pending", params, lambda: None)._open_journal("like_dispatch_pending")
    try:  # if this test is killed, the next lab command undoes the fault
        fault.inject(None)
        client.like(late, video)  # accepted all the same
        assert fault.verify_injected()["waiting_likes"] >= 1
        seen, pending = likes(late), waiting()
        assert (seen.cached, seen.stored_in_loaded, seen.counter) == (2, 1, 1)
        assert seen.viewer_cached and not seen.viewer_stored
        assert pending.pending == 1 and pending.oldest_at <= datetime.now(UTC)
        assert pending.viewer_waits and pending.viewer_since == pending.oldest_at
        assert waiting(early).pending == 1 and waiting(early).viewer_waits is False
        group = data(box.call("kafka_group_describe", {"group": LIKE_GROUP}))
        assert group.members and group.lag == 0
    finally:
        with experiment.uninterrupted():
            fault.recover()
            fault.verify_recovered()
            experiment.active_file().unlink()
        client.close()
    wait_until_stored(late, 15)
    assert waiting().pending == 0 and likes(late).counter == 2


def test_an_mcp_client_asks_the_running_system() -> None:
    """A process like the one an MCP client starts, with nothing but the read-only accounts."""
    who = ["--viewer", VIEWER, "--author", PUSH_AUTHOR, "--video", PUSH_VIDEO, "--since", "1m"]
    server = StdioServerParameters(
        command=sys.executable,
        args=["-m", "rootcause", "diagnose", "feed_missing", *who, "--mcp"],
        cwd=ROOT,
        env={"PATH": os.environ["PATH"], **AGENT_ENV},
    )

    async def ask() -> tuple[dict[str, Any], Any, Any]:
        async with McpClient(server) as client:
            about = (await client.call_tool("get_incident")).structured_content["incident"]
            window = about["window"]
            questions: dict[str, dict[str, Any]] = {
                "get_video_state": {"video_id": PUSH_VIDEO},
                "check_inbox_membership": {"viewer_id": VIEWER, "video_id": PUSH_VIDEO},
                "get_fanout_mode": {"author_id": PUSH_AUTHOR},
                "kafka_group_describe": {"group": GROUP},
                "mysql_table_indexes": {"table": "user_follow"},
                "prom_query_range": {"metric": "group_lag", "target": GROUP, "window": window},
                "loki_query_range": {"service": "streamhub-api", "window": window},
            }
            answers = {name: await client.call_tool(name, args) for name, args in questions.items()}
            stranger = await client.call_tool("get_video_state", {"video_id": PULL_VIDEO})
            return answers, stranger, await client.call_tool("diagnose_incident")

    answers, stranger, told = asyncio.run(ask())
    for name, answer in answers.items():
        assert not answer.is_error, (name, answer.content[0].text)
        assert answer.structured_content["result"]["source"] == "live"
    assert answers["get_video_state"].structured_content["result"]["data"]["status"] == "PUBLISHED"
    assert stranger.structured_content["result"]["error"]["code"] == ErrorCode.SCOPE_DENIED
    assert told.structured_content["report"]["verdict"] == "normal"
    assert told.structured_content["budget_left"]["calls"] < 20 - len(answers)


@pytest.fixture
def intake(tmp_path: Path) -> Iterator[httpx.Client]:
    """``python -m rootcause serve`` with a database of its own, and somebody on call who asks it."""
    name = f"test_{uuid.uuid4().hex}"
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    who = tmp_path / "who.toml"
    who.write_text(f'[[principal]]\nname = "oncall"\ntoken_sha256 = "{hashed("t")}"\nviewers = "*"\n')
    env = {  # and nothing that opens StreamHub's data
        "PATH": os.environ["PATH"],
        "ROOTCAUSE_DATABASE_URL": f"{AGENT_DB.rpartition('/')[0]}/{name}",
        "ROOTCAUSE_PRINCIPALS": str(who),
        "ROOTCAUSE_PROMETHEUS_URL": AGENT_ENV["ROOTCAUSE_PROMETHEUS_URL"],
        "ROOTCAUSE_ALERT_SECONDS": "2",
        "ROOTCAUSE_ALERT_QUIET_SECONDS": "60",
    }
    command = [sys.executable, "-m", "rootcause", "serve", "--port", str(port)]
    with psycopg.connect(AGENT_DB, autocommit=True) as connection:
        connection.execute(f"CREATE DATABASE {name}")
        with (tmp_path / "serve.log").open("wb") as log:
            process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log)
        try:
            sent = {"Authorization": "Bearer t"}
            with httpx.Client(base_url=f"http://127.0.0.1:{port}", headers=sent) as client:
                deadline = time.monotonic() + 20
                while True:
                    try:
                        if client.get("/healthz").json()["alerts_read_at"]:
                            break
                    except httpx.TransportError:
                        pass
                    assert time.monotonic() < deadline, (tmp_path / "serve.log").read_text()
                    time.sleep(0.1)
                yield client
            told = (tmp_path / "serve.log").read_text()
            assert "rootcause.audit caller=oncall incident=" in told and " alert=ServiceDown target=" in told
            assert AGENT_DB.partition("@")[2].partition("/")[0] not in told
        finally:
            process.terminate()
            process.wait(15)
            connection.execute(f"DROP DATABASE {name} WITH (FORCE)")


def test_a_stopped_worker_is_reported_by_alerts_and_by_a_user(intake: httpx.Client) -> None:
    def alerts() -> dict[tuple[str, str], Any]:
        """By alert and component."""
        found = {}
        for filed in intake.get("/incidents", params={"limit": 100}).json():
            for alert in filed["incident"]["alerts"]:
                labels = alert["labels"]
                key = (alert["name"], labels.get("consumergroup") or labels["service"])
                assert key not in found  # one firing, however often it is asked for
                found[key] = filed
        return found

    def wait(until: Callable[[dict[tuple[str, str], Any]], bool]) -> dict[tuple[str, str], Any]:
        deadline = time.monotonic() + 120
        while not until(found := alerts()):
            assert time.monotonic() < deadline, {k: v["quiet_since"] for k, v in found.items()}
            time.sleep(1)
        return found

    assert alerts() == {}
    fault = faults.WorkerDown()
    down = ("ServiceDown", "streamhub-worker")
    empty = {("ConsumerGroupEmpty", group) for group in (GROUP, LIKE_GROUP)}
    with experiment.uninterrupted():
        services.stop("worker")
        try:
            found = wait(lambda found: {down, *empty} <= found.keys())
            assert all(not filed["scope"]["viewer_ids"] for filed in found.values())

            # Prometheus forgets since when these have been true, and tells another start. Still the same.
            def starts() -> dict[str, str]:
                answer = httpx.get(f"{AGENT_ENV['ROOTCAUSE_PROMETHEUS_URL']}/api/v1/alerts").json()
                firing = [a for a in answer["data"]["alerts"] if a["state"] == "firing"]
                known = {target for _, target in (down, *empty)}
                return {
                    json.dumps(a["labels"], sort_keys=True): a["activeAt"]
                    for a in firing
                    if known & set(a["labels"].values())
                }

            before = starts()
            compose("restart", "prometheus")
            restarted = datetime.now(UTC).isoformat()

            def fire_again(now: dict[tuple[str, str], Any]) -> bool:
                seen = all(now[key]["last_seen_at"] > restarted for key in found)
                return seen and starts().keys() >= before.keys()

            wait(fire_again)
            time.sleep(5)  # two more looks of the service
            again = alerts()
            assert {k: v["incident"]["incident_id"] for k, v in again.items()}.items() >= {
                k: v["incident"]["incident_id"] for k, v in found.items()
            }.items()
            after = starts()
            assert len(before) >= 3 and all(before[labels] != after[labels] for labels in before)
            print("restarted:", len(before), len(after))
            complaint = {
                "entry": "complaint",
                "symptom": "feed_missing",
                "observed_at": datetime.now(UTC).isoformat(),
                "subject": {"viewer_id": VIEWER, "author_id": PUSH_AUTHOR, "video_id": PUSH_VIDEO},
            }
            replies = [
                intake.post("/incidents", json=complaint, headers={"Idempotency-Key": "k"}) for _ in range(2)
            ]
            assert [reply.status_code for reply in replies] == [201, 200]
        finally:
            fault.recover()
            fault.verify_recovered()
    ended = wait(lambda found: all(filed["quiet_since"] for filed in found.values()))
    assert {key: filed["incident"]["incident_id"] for key, filed in found.items()}.items() <= {
        key: filed["incident"]["incident_id"] for key, filed in ended.items()
    }.items()
    print("alerts:", sorted(ended))


def test_the_normal_pull_path() -> None:
    observed = normal.pull_author()
    assert normal.judge(observed)[0] == "control", observed


# ---- failures are not answers ----

ONE_PER_SOURCE = [
    ("get_video_state", {"video_id": PUSH_VIDEO}),
    ("check_pull_follow", {"viewer_id": VIEWER, "author_id": PULL_AUTHOR}),
    ("kafka_group_describe", {"group": GROUP}),
    ("prom_query_range", {"metric": "service_up", "target": "streamhub-api"}),
    ("loki_query_range", {"service": "streamhub-api"}),
]


def test_a_call_ends_when_the_incident_runs_out_of_time() -> None:
    with socket.create_server(("127.0.0.1", 0)) as server:
        config = pointed_at(server.getsockname()[1])
        config.timeout_seconds = 30
        for tool, args in ONE_PER_SOURCE:
            box = toolbox(config, wall_ms=500)
            result = call_with_window(box, tool, args)
            assert not result.ok and result.elapsed_ms < 1_500, tool


def pointed_at(port: int) -> ReadOnlySettings:
    return settings(
        mysql_port=port,
        redis_port=port,
        kafka_bootstrap=f"127.0.0.1:{port}",
        prometheus_url=f"http://127.0.0.1:{port}",
        loki_url=f"http://127.0.0.1:{port}",
        timeout_seconds=1,
    )


def call_with_window(box: Toolbox, tool: str, args: dict[str, Any]) -> ToolResult[Any]:
    now = datetime.now(UTC)
    window = {"start": (now - timedelta(minutes=1)).isoformat(), "end": now.isoformat()}
    return box.call(tool, args | ({"window": window} if tool in STRETCHES else {}))


@pytest.mark.parametrize(("tool", "args"), ONE_PER_SOURCE)
def test_closed_port_and_silent_server(tool: str, args: dict[str, Any]) -> None:
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
        silent = call_with_window(toolbox(pointed_at(port)), tool, args)
    closed = call_with_window(toolbox(pointed_at(port)), tool, args)
    for result in (silent, closed):
        assert not result.ok and result.data is None
        assert result.error.code in (ErrorCode.TIMEOUT, ErrorCode.SOURCE_UNAVAILABLE)
        assert len(result.evidence_ids) == 1
        assert result.elapsed_ms < 2_500  # two attempts of one second, no hidden retries


def test_wrong_password_is_not_an_empty_answer() -> None:
    config = settings(mysql_password="wrong", redis_password="wrong")
    for tool, args in ONE_PER_SOURCE[:2]:
        result = toolbox(config).call(tool, args)
        assert not result.ok and "wrong" not in result.error.message


def test_a_recording_holds_the_scene_and_not_the_answer() -> None:
    """The shortest run that has an impact. The injected fault, its record and the lab stay out of sight."""
    command = [sys.executable, "-m", "lab", "experiment", "worker_down"]
    run = subprocess.run([*command, "record=true", "hold=20", "likes_too=2"], capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    incident_id = run.stdout.split()[0]
    truth = json.loads((experiment.truth_dir() / incident_id / "truth.json").read_text(encoding="utf-8"))
    assert truth["validity"] == "effective" and truth["recording"]["unseen_at_cutoff"]
    assert truth["also_affected"].keys() == {"likes"}  # the same worker stores them
    assert truth["recording"]["live_check"]["only_replay"] == 0
    folder = snapshot_dir() / incident_id
    text = "".join(file.read_text(encoding="utf-8") for file in folder.iterdir())
    for word in (*experiment.SCENARIOS, "rootx", "experiment", "inject", str(ROOT), "hostname"):
        assert word not in text, word

    recorded = snapshot.load(folder)
    box = Toolbox(
        run_id="replay",
        scope=recorded.scope,
        window=recorded.incident.window,
        baseline=recorded.incident.baseline,
        budget=BudgetMeter(Budget(calls=20, heavy_calls=2, tokens=0, wall_ms=60_000)),
        backend=ReplayBackend(recorded),
    )
    window = recorded.incident.window.model_dump(mode="json")
    for group in (GROUP, probe.LIKE_GROUP):
        state = data(box.call("kafka_group_describe", {"group": group}))
        assert state.members == 0 and sum(p.lag for p in state.partitions) > 0
    up = {"metric": "service_up", "target": "streamhub-worker", "window": window, "step_seconds": 5}
    assert data(box.call("prom_query_range", up)).samples[-1].value == 0
    for part in (recorded.incident.window, recorded.incident.baseline):
        for service in ("streamhub-api", "streamhub-worker"):
            logs = box.call("loki_query_range", {"service": service, "window": part.model_dump(mode="json")})
            assert logs.ok and box.evidence[logs.evidence_ids[0]].complete
    names = recorded.incident.subject.model_dump(include={"viewer_id", "video_id"})
    assert not data(box.call("check_inbox_membership", names)).present
    assert all(e.available_at <= recorded.manifest.as_of for e in box.evidence.values())


def logged(name: str) -> tuple[list[tuple[datetime, dict[str, Any]]], datetime]:
    """What the log file of a service holds now, and from when on every line is in there: at midnight and
    when it is full, StreamHub begins another one."""
    lines = (LOGS / f"streamhub-{name}.json").read_text(encoding="utf-8").splitlines()
    entries = [(datetime.fromisoformat(e["@timestamp"]).astimezone(UTC), e) for e in map(json.loads, lines)]
    # Threads that log at the same moment may write in another order.
    entries.sort(key=lambda entry: entry[0])
    return entries, entries[0][0] + timedelta(seconds=2)


def test_the_log_store_holds_what_the_services_wrote() -> None:
    """Against the files themselves, which is where every line comes from."""
    end = datetime.now(UTC) - timedelta(seconds=5)
    compared = 0
    for name in ("api", "worker"):
        entries, first = logged(name)
        window = TimeWindow(start=max(first, end - timedelta(minutes=110)), end=end)
        written = [
            entry["logger_name"]
            for at, entry in entries
            if entry["level"] in ("WARN", "ERROR") and window.start <= at < window.end
        ]
        args = TOOLS["loki_query_range"].args(service=f"streamhub-{name}", window=window)
        seen = LiveBackend(settings()).run("loki_query_range", args, 5)
        assert Counter(line.logger for line in seen.data.lines) == Counter(written[-500:])
        assert seen.complete == (len(written) < 500)
        compared += len(written)
    assert compared, "run an experiment first: it leaves warnings"


def test_a_stopped_collector_does_not_pass_for_a_quiet_service() -> None:
    def ask(start: datetime, end: datetime) -> Any:
        args = TOOLS["loki_query_range"].args(
            service="streamhub-api", window=TimeWindow(start=start, end=end)
        )
        return LiveBackend(settings()).run("loki_query_range", args, 5)

    services.stop(services.SHIPPER)
    try:
        stopped = datetime.now(UTC)
        time.sleep(1)
        with pytest.raises(ToolFailure, match="no proof") as failure:
            ask(stopped, datetime.now(UTC))
        assert failure.value.code is ErrorCode.SOURCE_UNAVAILABLE and failure.value.no_data
        assert not ask(stopped - timedelta(seconds=30), stopped).complete
    finally:
        services.start_shipper()
    deadline = time.monotonic() + 30
    while not (seen := ask(stopped - timedelta(seconds=30), stopped + timedelta(seconds=1))).complete:
        assert time.monotonic() < deadline, seen.data.collected_until  # it makes up for the time in between
        time.sleep(0.2)


def test_a_log_store_that_lost_everything_is_filled_again() -> None:
    """The shipper keeps running and has to notice. Until then the tool must not take the empty store for a
    quiet service."""
    end = datetime.now(UTC) - timedelta(seconds=5)
    # Only from the current file: what an older one held is gone for good, and the tool says so.
    _, first = logged("worker")
    window = TimeWindow(start=max(first, end - timedelta(minutes=60)), end=end)
    args = TOOLS["loki_query_range"].args(service="streamhub-worker", window=window)

    def ask() -> Any:
        try:
            return LiveBackend(settings()).run("loki_query_range", args, 5)
        except ToolFailure:
            return None

    before = ask()
    assert before and before.data.collected_until == end
    control.compose("up", "-d", "--force-recreate", "--no-deps", "loki")
    deadline = time.monotonic() + 60
    while not (after := ask()) or after.data.collected_until < end:
        assert time.monotonic() < deadline
        time.sleep(0.1)
    # The newest 500, if there are more.
    assert after.complete == before.complete and after.data.lines == before.data.lines


def test_the_change_log_tool_reads_what_operators_wrote(box: Toolbox) -> None:
    with probe.root_connection() as connection, connection.cursor() as cursor:
        cursor.execute("DELETE FROM rootcause.change_log")
        for minutes in (2, 30, 90):
            cursor.execute(
                "INSERT INTO rootcause.change_log (changed_at, service, kind, summary)"
                " VALUES (UTC_TIMESTAMP(3) - INTERVAL %s MINUTE, 'mysql', 'schema', %s)",
                (minutes, f"{minutes} minutes ago"),
            )
    changes = data(box.call("change_log", {"minutes": 60})).changes
    assert [c.summary for c in changes] == ["2 minutes ago", "30 minutes ago"]
    assert abs((datetime.now(UTC) - changes[0].at).total_seconds() - 120) < 5
