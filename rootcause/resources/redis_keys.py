"""Python twin of StreamHub's ``RedisKeys`` for the keys the core probes read.

tests/fixtures/redis_keys.json holds vectors produced by the Java class, so the two cannot drift silently.
"""

LIKE_SHARDS = 16
_MASK = 0xFFFF_FFFF_FFFF_FFFF


def inbox(user_id: int) -> str:
    return f"inbox:{user_id}"


def outbox(author_id: int) -> str:
    return f"outbox:{author_id}"


def pull_follow(user_id: int) -> str:
    return f"pull_follow:{user_id}"


def fanout_mode(author_id: int) -> str:
    return f"fanout_mode:{author_id}"


def feed_deleted(video_id: int) -> str:
    return f"feed:deleted:{video_id}"


def like_shard(user_id: int) -> int:
    """SplitMix64 finalizer, as in Java, on 64-bit unsigned arithmetic."""
    z = (user_id + 0x9E37_79B9_7F4A_7C15) & _MASK
    z = ((z ^ (z >> 30)) * 0xBF58_476D_1CE4_E5B9) & _MASK
    z = ((z ^ (z >> 27)) * 0x94D0_49BB_1331_11EB) & _MASK
    return (z ^ (z >> 31)) % LIKE_SHARDS


def like_set(video_id: int, shard: int) -> str:
    if not 0 <= shard < LIKE_SHARDS:
        raise ValueError(f"shard out of range: {shard}")
    return f"like:{{{video_id}:{shard}}}"


def like_set_for(video_id: int, user_id: int) -> str:
    return like_set(video_id, like_shard(user_id))


def like_sets(video_id: int) -> list[str]:
    return [like_set(video_id, shard) for shard in range(LIKE_SHARDS)]
