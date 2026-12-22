"""Against the running lab: python -m lab up, then pytest -m lab."""

import socket
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pymysql
import pytest
from redis.cluster import RedisCluster
from redis.exceptions import NoPermissionError

from lab import seed
from lab.config import AGENT_ENV, MYSQL_PORT
from rootcause.config import ReadOnlySettings
from rootcause.contracts.base import Budget, ErrorCode, TimeWindow, ToolResult
from rootcause.contracts.incident import Scope
from rootcause.tools.budget import BudgetMeter
from rootcause.tools.live import LiveBackend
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


def toolbox(config: ReadOnlySettings) -> Toolbox:
    now = datetime.now(UTC)
    scope = Scope(
        scope_ref="lab",
        environment="lab",
        viewer_ids={VIEWER, STRANGER},
        author_ids={PUSH_AUTHOR, PULL_AUTHOR},
        video_ids={PUSH_VIDEO, PULL_VIDEO, "999"},
    )
    return Toolbox(
        run_id="lab",
        scope=scope,
        window=TimeWindow(start=now - timedelta(minutes=5), end=now),
        budget=BudgetMeter(Budget(calls=99, heavy_calls=9, tokens=0, wall_ms=120_000)),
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
        "SELECT * FROM auth_account",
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


# ---- what the tools see ----


def test_push_path(box: Toolbox) -> None:
    assert data(box.call("get_video_state", {"video_id": PUSH_VIDEO})).status == "PUBLISHED"
    assert not data(box.call("get_video_state", {"video_id": "999"})).exists
    relation = {"author_id": PUSH_AUTHOR}
    assert data(box.call("check_follow_relation", {"viewer_id": VIEWER, **relation})).following
    assert not data(box.call("check_follow_relation", {"viewer_id": STRANGER, **relation})).following
    mode = data(box.call("get_fanout_mode", relation))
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


def follower_page_plan(box: Toolbox) -> Any:
    digests = data(box.call("mysql_top_digests", {"limit": 20})).digests
    page = next(row for row in digests if row.statement.startswith(FOLLOWER_PAGE))
    return data(box.call("mysql_explain", {"digest_id": page.digest_id})).accesses[0]


def test_missing_index_is_visible_in_the_plan_and_the_index_list(box: Toolbox) -> None:
    assert follower_page_plan(box).key == "idx_followers"
    assert data(box.call("mysql_table_indexes", {"table": "user_follow"})).missing == []
    root = pymysql.connect(
        host="127.0.0.1", port=MYSQL_PORT, user="root", password="root", database="streamhub"
    )
    with root, root.cursor() as cursor:
        cursor.execute("ALTER TABLE user_follow DROP INDEX idx_followers")
        try:
            assert follower_page_plan(box).key == "PRIMARY"
            indexes = box.call("mysql_table_indexes", {"table": "user_follow"})
        finally:
            cursor.execute("ALTER TABLE user_follow ADD INDEX idx_followers (followee_id, follower_id)")
    assert data(indexes).missing == ["idx_followers"]
    assert box.evidence[indexes.evidence_ids[0]].anomalous


# ---- failures are not answers ----

ONE_PER_SOURCE = [
    ("get_video_state", {"video_id": PUSH_VIDEO}),
    ("check_pull_follow", {"viewer_id": VIEWER, "author_id": PULL_AUTHOR}),
    ("kafka_group_describe", {"group": GROUP}),
    ("prom_query_range", {"metric": "service_up", "target": "streamhub-api"}),
]


def pointed_at(port: int) -> ReadOnlySettings:
    return settings(
        mysql_port=port,
        redis_port=port,
        kafka_bootstrap=f"127.0.0.1:{port}",
        prometheus_url=f"http://127.0.0.1:{port}",
        timeout_seconds=1,
    )


def call_with_window(box: Toolbox, tool: str, args: dict[str, Any]) -> ToolResult[Any]:
    now = datetime.now(UTC)
    window = {"start": (now - timedelta(minutes=1)).isoformat(), "end": now.isoformat()}
    return box.call(tool, args | ({"window": window} if tool == "prom_query_range" else {}))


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
        assert result.elapsed_ms < 10_000


def test_wrong_password_is_not_an_empty_answer() -> None:
    config = settings(mysql_password="wrong", redis_password="wrong")
    for tool, args in ONE_PER_SOURCE[:2]:
        result = toolbox(config).call(tool, args)
        assert not result.ok and "wrong" not in result.error.message
