"""Python twin of StreamHub's ``RedisKeys`` for the keys the core probes read.

Ids are the strings used by the contracts. scripts/verify_streamhub.py runs the Java class and compares it
with tests/fixtures/redis_keys.json, and the unit tests compare this module with the same file.
"""

LIKE_SHARDS = 16
_MASK = 0xFFFF_FFFF_FFFF_FFFF


def inbox(user_id: str) -> str:
    return f"inbox:{user_id}"


def outbox(author_id: str) -> str:
    return f"outbox:{author_id}"


def pull_follow(user_id: str) -> str:
    return f"pull_follow:{user_id}"


def fanout_mode(author_id: str) -> str:
    return f"fanout_mode:{author_id}"


def feed_deleted(video_id: str) -> str:
    return f"feed:deleted:{video_id}"


def like_shard(user_id: str) -> int:
    """SplitMix64 finalizer, as in Java, on 64-bit unsigned arithmetic."""
    z = (int(user_id) + 0x9E37_79B9_7F4A_7C15) & _MASK
    z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & _MASK
    z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & _MASK
    return (z ^ (z >> 31)) % LIKE_SHARDS


def like_set(video_id: str, shard: int) -> str:
    if not 0 <= shard < LIKE_SHARDS:
        raise ValueError(f"shard out of range: {shard}")
    return f"like:{{{video_id}:{shard}}}"


def like_set_for(video_id: str, user_id: str) -> str:
    return like_set(video_id, like_shard(user_id))


def like_sets(video_id: str) -> list[str]:
    return [like_set(video_id, shard) for shard in range(LIKE_SHARDS)]
