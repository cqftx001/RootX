"""Fixed data for the following feed: a few named users, and enough followers for a missing index to hurt.

The worker itself builds the timelines from Kafka events.
"""

import json
import time
import uuid
from datetime import UTC, datetime, timedelta

import pymysql
from confluent_kafka import Producer
from redis.cluster import RedisCluster

from lab.config import KAFKA_BOOTSTRAP, MYSQL_PORT, REDIS_PASSWORD, REDIS_PORTS

VIEWER = 101
STRANGER = 102  # follows nobody
PUSH_AUTHOR = 202
PULL_AUTHOR = 203
PUSH_VIDEO = 303
PULL_VIDEO = 304
UNFINISHED_VIDEO = 305  # still transcoding
FANS = range(1000, 1200)

# The load. Every fan follows 20 of the PUSH and 2 of the PULL authors, and 80 authors who never publish.
# Those rows make the table large (2 million), which is what the index is for.
LOAD_FANS = range(100_000, 120_000)
LOAD_FANS_PER_AUTHOR = 2_000
PUSH_AUTHORS = range(2_000, 2_200)
PULL_AUTHORS = range(2_200, 2_220)
QUIET_AUTHORS = range(10_000, 10_080)
READERS = LOAD_FANS[-10:]  # the fan-out goes by id, so each of these is the last one some authors reach

MEDIA_MD5 = "0" * 32  # known media, so that an upload publishes at once and needs no object storage
MEDIA_SIZE = 1
PASSWORD = "Lab-pass-123"  # of the lab's own accounts
PASSWORD_HASH = "$2b$04$hxmqwFNeffWuc1bAJa6aVuCpZx5xbps5T1Fwj8dBUtGe2PPVtoLlG"

TABLES = ("user_follow", "user_stat", "video_info", "video_media_file", "auth_account", "auth_session")
# Not FLUSHALL: the api creates its Bloom filter once, at startup, and fails without it.
FEED_KEYS = ("inbox:*", "outbox:*", "pull_follow:*", "fanout_mode:*", "feed:deleted:*", "pool:new")


def fans_of(author: int) -> list[int]:
    size = len(LOAD_FANS)
    return [LOAD_FANS[(i * 10 + author * 7) % size] for i in range(LOAD_FANS_PER_AUTHOR)]


def readers_of(author: int) -> list[int]:
    fans = set(fans_of(author))
    return [reader for reader in READERS if reader in fans]


def email(user: int) -> str:
    return f"lab{user}@streamhub.test"


def app_connection() -> pymysql.Connection:
    """The application's own account: only the lab may write."""
    return pymysql.connect(
        host="127.0.0.1",
        port=MYSQL_PORT,
        user="streamhub",
        password="streamhub",
        database="streamhub",
        init_command="SET time_zone = '+00:00'",
        autocommit=False,
    )


def app_redis() -> RedisCluster:
    return RedisCluster(host="127.0.0.1", port=REDIS_PORTS[0], password=REDIS_PASSWORD, decode_responses=True)


def seed(timeout: float = 60) -> None:
    """Replaces everything in the three tables and in Redis. The caller checks that this is our lab."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    published = now - timedelta(minutes=1)
    users = [VIEWER, STRANGER, PUSH_AUTHOR, PULL_AUTHOR, *FANS]
    follows = [(fan, author) for author in (PUSH_AUTHOR, PULL_AUTHOR) for fan in (VIEWER, *FANS)]
    videos = [
        (PUSH_VIDEO, PUSH_AUTHOR, "PUBLISHED", published),
        (PULL_VIDEO, PULL_AUTHOR, "PUBLISHED", published),
        (UNFINISHED_VIDEO, PUSH_AUTHOR, "TRANSCODING", None),
    ]
    with app_connection() as connection, connection.cursor() as cursor:
        for table in TABLES:
            cursor.execute(f"TRUNCATE TABLE {table}")
        cursor.executemany(
            "INSERT INTO user_stat (user_id, follower_count, fanout_mode) VALUES (%s, %s, %s)",
            [
                (
                    user,
                    sum(author == user for _, author in follows),
                    "PULL" if user == PULL_AUTHOR else "PUSH",
                )
                for user in users
            ],
        )
        cursor.executemany("INSERT INTO user_follow (follower_id, followee_id) VALUES (%s, %s)", follows)
        cursor.executemany(
            "INSERT INTO video_info (id, author_id, title, md5, size_bytes, object_key, status, published_at,"
            " event_id) VALUES (%s, %s, 'lab', %s, 1, 'lab', %s, %s, %s)",
            [(vid, author, MEDIA_MD5, status, at, str(uuid.uuid4())) for vid, author, status, at in videos],
        )
        seed_load(cursor)
        connection.commit()
        cursor.execute("ANALYZE TABLE user_follow")

    redis = app_redis()
    for pattern in FEED_KEYS:
        delete_keys(redis, pattern)
    # What the worker does when someone follows a PULL author.
    for user in (VIEWER, *FANS):
        redis.sadd(f"pull_follow:{user}", PULL_AUTHOR)
    pipeline = redis.pipeline()
    for author in PULL_AUTHORS:
        for fan in fans_of(author):
            pipeline.sadd(f"pull_follow:{fan}", author)
    pipeline.execute()

    for video, author in ((PUSH_VIDEO, PUSH_AUTHOR), (PULL_VIDEO, PULL_AUTHOR)):
        publish(video, author, published.replace(tzinfo=UTC))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pushed = redis.zscore(f"inbox:{FANS[-1]}", PUSH_VIDEO) and redis.zscore(f"inbox:{VIEWER}", PUSH_VIDEO)
        if pushed and redis.zscore(f"outbox:{PULL_AUTHOR}", PULL_VIDEO):
            return
        time.sleep(0.2)
    raise SystemExit("the worker did not build the timelines in time")


def seed_load(cursor: pymysql.cursors.Cursor) -> None:
    cursor.execute(
        "INSERT INTO video_media_file"
        " (md5, size_bytes, object_key, playback_key, cover_key, duration_seconds)"
        " VALUES (%s, %s, 'lab', 'lab.mp4', 'lab.jpg', 1)",
        (MEDIA_MD5, MEDIA_SIZE),
    )
    cursor.executemany(
        "INSERT INTO user_stat (user_id, follower_count, fanout_mode) VALUES (%s, %s, %s)",
        [(author, LOAD_FANS_PER_AUTHOR, "PUSH") for author in PUSH_AUTHORS]
        + [(author, LOAD_FANS_PER_AUTHOR, "PULL") for author in PULL_AUTHORS],
    )
    cursor.executemany(
        "INSERT INTO auth_account (id, email, password_hash, created_at, updated_at)"
        " VALUES (%s, %s, %s, NOW(3), NOW(3))",
        [(user, email(user), PASSWORD_HASH) for user in (*PUSH_AUTHORS, *PULL_AUTHORS, *READERS)],
    )
    cursor.execute(f"SET SESSION cte_max_recursion_depth = {len(LOAD_FANS)}")
    cursor.execute(
        "INSERT INTO user_follow (follower_id, followee_id) WITH RECURSIVE"
        " fans (id) AS (SELECT %s UNION ALL SELECT id + 1 FROM fans WHERE id < %s),"
        " authors (id) AS (SELECT %s UNION ALL SELECT id + 1 FROM authors WHERE id < %s)"
        " SELECT fans.id, authors.id FROM fans, authors ORDER BY 1, 2",
        (LOAD_FANS[0], LOAD_FANS[-1], QUIET_AUTHORS[0], QUIET_AUTHORS[-1]),
    )
    rows = sorted((fan, author) for author in (*PUSH_AUTHORS, *PULL_AUTHORS) for fan in fans_of(author))
    cursor.executemany("INSERT INTO user_follow (follower_id, followee_id) VALUES (%s, %s)", rows)


def delete_keys(redis: RedisCluster, pattern: str) -> None:
    pipeline = redis.pipeline()
    for key in redis.scan_iter(match=pattern, count=1000):
        pipeline.delete(key)
    pipeline.execute()


def publish_garbage(video: int, author: int) -> datetime:
    """A published video whose event no consumer can read: they retry nothing and move it to the DLQ. Returns
    the time of the publication."""
    at = datetime.now(UTC)
    at = at.replace(microsecond=at.microsecond // 1000 * 1000)
    with app_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO video_info (id, author_id, title, md5, size_bytes, object_key, status, published_at,"
            " event_id) VALUES (%s, %s, 'lab', %s, 1, 'lab', 'PUBLISHED', %s, %s)",
            (video, author, MEDIA_MD5, at.replace(tzinfo=None), str(uuid.uuid4())),
        )
        connection.commit()
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "partitioner": "murmur2_random"})
    producer.produce("video.published", key=str(video), value=b"not json")
    if producer.flush(10):
        raise SystemExit("Kafka did not accept the event")
    return at


def remove(video: int) -> None:
    with app_connection() as connection, connection.cursor() as cursor:
        cursor.execute("DELETE FROM video_info WHERE id = %s", (video,))
        connection.commit()


def publish(video: int, author: int, at: datetime) -> None:
    """Sends the event the transcoder would send."""
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "partitioner": "murmur2_random"})  # as Java
    event = {
        "eventId": str(uuid.uuid4()),
        "videoId": video,
        "authorId": author,
        "occurredAt": at.isoformat().replace("+00:00", "Z"),
    }
    producer.produce(
        "video.published",
        key=str(video),
        value=json.dumps(event),
        headers={"__TypeId__": "com.streamhub.common.event.VideoPublished"},
    )
    if producer.flush(10):
        raise SystemExit("Kafka did not accept the publish event")
