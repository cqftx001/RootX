"""Two cases that look wrong and are not. N01: a PULL author's new video is not in the fan's inbox. N02: a
like is in Redis and not yet in MySQL, here because the worker is being restarted."""

import time
from typing import Any

from lab import probe, seed
from lab.stages import LATE_SECONDS, Stage
from lab.traffic import Client

PAGE = 10


def pull_author() -> dict[str, Any]:
    viewer = seed.READERS[0]
    author, other = [a for a in seed.PULL_AUTHORS if viewer in seed.fans_of(a)][:2]
    client = Client([viewer, author, other])
    redis = seed.app_redis()

    def publish(by: int) -> str:
        video = client.publish(by)
        deadline = time.monotonic() + 15
        while redis.zscore(f"outbox:{by}", video) is None:
            if time.monotonic() > deadline:
                raise TimeoutError(f"video {video} did not reach the outbox")
            time.sleep(0.1)
        return video

    def page(cursor: str | None = None) -> tuple[list[str], str | None]:
        body = client.feed(viewer, cursor, PAGE)
        return [item["videoId"] for item in body["items"]], body["nextCursor"]

    try:
        for _ in range(PAGE + 1):  # so that there is a second page
            publish(other)
        _, old_cursor = page()
        video = publish(author)
        first_page, _ = page()
        older_page, _ = page(old_cursor)
        with probe.root_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM streamhub.user_follow WHERE follower_id = %s AND followee_id = %s",
                (viewer, author),
            )
            following = cursor.fetchone()[0] == 1
            cursor.execute("SELECT fanout_mode FROM streamhub.user_stat WHERE user_id = %s", (author,))
            mode = cursor.fetchone()[0]
        result = {
            "viewer_id": str(viewer),
            "author_id": str(author),
            "video_id": video,
            "old_cursor": old_cursor,
            "mode": mode,
            "following": following,
            "in_pull_follow": bool(redis.sismember(f"pull_follow:{viewer}", author)),
            "in_outbox": redis.zscore(f"outbox:{author}", video) is not None,
            "in_inbox": redis.zscore(f"inbox:{viewer}", video) is not None,
            "on_refreshed_first_page": video in first_page,
            "on_page_of_old_cursor": video in older_page,
        }
        for _ in range(PAGE):
            publish(other)
        first_page, cursor_text = page()
        later: list[str] = []
        while cursor_text and video not in later and len(later) < 10 * PAGE:  # other authors publish, too
            videos, cursor_text = page(cursor_text)
            later += videos
        return result | {
            "on_first_page_after_ten_newer": video in first_page,
            "on_later_page_after_ten_newer": video in later,
        }
    finally:
        client.close()


EXPECTED = {
    "mode": "PULL",
    "following": True,
    "in_pull_follow": True,
    "in_outbox": True,
    "in_inbox": False,
    "on_refreshed_first_page": True,
    "on_page_of_old_cursor": False,
    "on_first_page_after_ten_newer": False,
    "on_later_page_after_ten_newer": True,
}


def judge(observed: dict[str, Any]) -> tuple[str, str]:
    if wrong := [name for name, value in EXPECTED.items() if observed.get(name) != value]:
        return "environment_failure", f"not the normal PULL path: {', '.join(wrong)}"
    return "control", "visible through the outbox, absent from the inbox"


def judge_window(symptom: Stage) -> tuple[str, str]:
    """Some likes had to wait for the worker, but none for as long as a user would call late."""
    slowest = f"the slowest like took {symptom.delay_max or 0:.1f} s"
    in_time = symptom.unseen == 0 and symptom.delay_max is not None and symptom.delay_max < LATE_SECONDS
    if symptom.requests_failed or not in_time:
        return "environment_failure", f"{slowest}, {symptom.unseen} were not seen: no harmless window"
    return "control", slowest
