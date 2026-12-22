import com.streamhub.common.redis.RedisKeys;

import java.util.stream.Collectors;
import java.util.stream.LongStream;

/** Prints tests/fixtures/redis_keys.json from StreamHub's real key builder. Run by verify_streamhub.py. */
public class RedisKeyVectors {
    public static void main(String[] args) {
        String shards = LongStream.of(1L, 2L, 15L, 16L, 17L, 101L, 202L, 4096L, 123456789L, 1868922112345678848L,
                        1868922112345678849L, 1999999999999999999L, Long.MAX_VALUE)
                .mapToObj(id -> "    \"" + id + "\": " + RedisKeys.likeShard(id))
                .collect(Collectors.joining(",\n"));
        String likeSets = RedisKeys.likeSets(303L).stream()
                .map(key -> "    \"" + key + "\"")
                .collect(Collectors.joining(",\n"));
        System.out.printf("""
                {
                  "like_shard": {
                %s
                  },
                  "like_sets": [
                %s
                  ],
                  "keys": {
                    "inbox": "%s",
                    "outbox": "%s",
                    "pull_follow": "%s",
                    "fanout_mode": "%s",
                    "feed_deleted": "%s",
                    "like_set_for": "%s"
                  }
                }
                """, shards, likeSets, RedisKeys.inbox(101L), RedisKeys.outbox(202L), RedisKeys.pullFollow(101L),
                RedisKeys.fanoutMode(202L), RedisKeys.feedDeleted(303L), RedisKeys.likeSetFor(303L, 101L));
    }
}
