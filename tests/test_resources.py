import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from rootcause.contracts.incident import Subject
from rootcause.resources import INVENTORY, UnknownTargetError, redis_keys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import verify_streamhub

VECTORS = json.loads((Path(__file__).parent / "fixtures" / "redis_keys.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(("user_id", "shard"), VECTORS["like_shard"].items())
def test_like_shard_matches_java(user_id: str, shard: int) -> None:
    assert redis_keys.like_shard(user_id) == shard


def test_keys_match_java() -> None:
    subject = Subject(viewer_id="101", author_id="202", video_id="303")
    assert VECTORS["keys"] == {
        "inbox": redis_keys.inbox(subject.viewer_id),
        "outbox": redis_keys.outbox(subject.author_id),
        "pull_follow": redis_keys.pull_follow(subject.viewer_id),
        "fanout_mode": redis_keys.fanout_mode(subject.author_id),
        "feed_deleted": redis_keys.feed_deleted(subject.video_id),
        "like_set_for": redis_keys.like_set_for(subject.video_id, subject.viewer_id),
    }
    assert VECTORS["like_sets"] == redis_keys.like_sets(subject.video_id)


def test_inventory_prefixes_are_exactly_the_ones_java_builds() -> None:
    keys = VECTORS["keys"].values()
    used = {prefix for prefix in INVENTORY.redis_prefixes if any(key.startswith(prefix) for key in keys)}
    assert used == set(INVENTORY.redis_prefixes)
    assert all(key.startswith(INVENTORY.redis_prefixes) for key in keys)


@pytest.mark.parametrize("shard", [-1, 16])
def test_shard_out_of_range(shard: int) -> None:
    with pytest.raises(ValueError, match="out of range"):
        redis_keys.like_set("303", shard)


def test_aliases_resolve_to_one_canonical_target() -> None:
    expected = "user_follow.idx_followers"
    for name in (expected, "idx_followers", "user_follow(followee_id,follower_id)"):
        assert INVENTORY.canonical_target("mysql.missing_index", name) == expected


@pytest.mark.parametrize(
    ("kind", "target"),
    [
        ("mysql.missing_index", "video_info.idx_video_author"),  # F02, optional
        ("kafka.consumer_slow", "streamhub-worker"),  # an intermediate symptom, never a root cause
    ],
)
def test_unregistered_causes_are_rejected(kind: str, target: str) -> None:
    with pytest.raises(UnknownTargetError):
        INVENTORY.canonical_target(kind, target)


@pytest.fixture
def streamhub(tmp_path: Path) -> Path:
    """A miniature StreamHub with the same layout as the real one."""
    files = {
        "streamhub-common/src/main/java/com/KafkaTopics.java": """
            public static final String USER_FOLLOW = "user.follow";
            public static final String DLQ_SUFFIX = ".DLQ";""",
        "streamhub-worker/src/main/java/com/FeedWorker.java": """
            @KafkaListener(id = FOLLOW, groupId = "feed-follow", autoStartup = "false",
                    topics = KafkaTopics.USER_FOLLOW)
            public void onFollow() {}
            @KafkaListener(topics = KafkaTopics.USER_FOLLOW + KafkaTopics.DLQ_SUFFIX,
                    groupId = "feed-dead")
            public void onDead() {}""",
        "streamhub-worker/src/main/resources/application.yml": """
spring:
  application:
    name: streamhub-worker
""",
        "streamhub-user/src/main/resources/db/migration/user/V2001__a.sql": """
CREATE TABLE user_follow (
    follower_id BIGINT NOT NULL, -- INDEX commented_out (follower_id)
    followee_id BIGINT NOT NULL,
    PRIMARY KEY (follower_id, followee_id),
    INDEX idx_old (followee_id)
) ENGINE = InnoDB;
CREATE TABLE user_stat (
    user_id BIGINT PRIMARY KEY,
    follower_count BIGINT NOT NULL
) ENGINE = InnoDB;
CREATE TABLE gone (
    id BIGINT PRIMARY KEY
) ENGINE = InnoDB;""",
        "streamhub-user/src/main/resources/db/migration/user/V2002__b.sql": """
ALTER TABLE user_follow DROP INDEX idx_old, ADD INDEX idx_followers (followee_id, follower_id);
DROP TABLE IF EXISTS gone;""",
    }
    for name, content in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    return tmp_path


def test_drift_check_reads_the_final_state_and_reports_every_difference(streamhub: Path) -> None:
    assert verify_streamhub.read_indexes(streamhub) == {
        "user_follow": {
            "PRIMARY": ("follower_id", "followee_id"),
            "idx_followers": ("followee_id", "follower_id"),
        },
        "user_stat": {"PRIMARY": ("user_id",)},
    }
    matching = replace(
        INVENTORY,
        services=frozenset({"streamhub-worker"}),
        topics=frozenset({"user.follow"}),
        consumer_groups={"feed-follow": "user.follow"},
        tables=verify_streamhub.read_indexes(streamhub),
    )
    assert verify_streamhub.find_drift(streamhub, matching) == []

    wrong = replace(
        matching,
        services=frozenset({"streamhub-nope"}),
        topics=frozenset({"nope.topic"}),
        consumer_groups={"feed-follow": "video.published", "feed-dead": "user.follow"},
        tables={"user_stat": {"PRIMARY": ("follower_count",)}},
    )
    assert len(verify_streamhub.find_drift(streamhub, wrong)) == 5
