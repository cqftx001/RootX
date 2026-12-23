"""The steps a diagnosis can take next. Rules, search and model all choose from this list, so that they differ
in what they choose and not in what they are able to see."""

from collections.abc import Callable
from dataclasses import dataclass

from rootcause.diagnosis import facts as f
from rootcause.diagnosis.casebook import Casebook, windows


@dataclass(frozen=True)
class Check:
    name: str
    purpose: str
    calls: int  # at most
    tools: tuple[str, ...]
    run: Callable[[Casebook], object]
    heavy: int = 0
    after: str | None = None  # needs what this other check finds


def delivery(case: Casebook) -> None:
    s = case.incident.subject
    pair = {"viewer_id": s.viewer_id, "author_id": s.author_id}
    case.ask("get_video_state", video_id=s.video_id)
    case.ask("check_follow_relation", **pair)
    case.ask("get_fanout_mode", author_id=s.author_id)
    if f.mode(case) == "PULL":
        pull = case.ask("check_pull_follow", **pair)
        case.ask("check_outbox_membership", author_id=s.author_id, video_id=s.video_id)
    # A video from before its author's upgrade to PULL was pushed, and the fan sees it all the same.
    if f.mode(case) != "PULL" or (pull.data and not pull.data.present):
        case.ask("check_inbox_membership", viewer_id=s.viewer_id, video_id=s.video_id)
    if all(judge(case).holds for judge in (f.waits_in_outbox, f.pull_entry_missing, f.not_in_inbox)):
        f.ask_follow(case)
        case.renew("check_pull_follow", **pair)  # the follow may have come through just before
        case.renew("check_follow_relation", **pair)  # or have been taken back


def _rates(metric: str, target: str) -> Callable[[Casebook], object]:
    def run(case: Casebook) -> None:
        for window in windows(case.incident):
            case.ask("prom_query_range", **f.series_args(metric, target, window))

    return run


def _during(metric: str, target: str) -> Callable[[Casebook], object]:
    return lambda case: case.ask("prom_query_range", **f.series_args(metric, target, case.incident.window))


def _statements(case: Casebook) -> None:
    for window in windows(case.incident):
        case.ask("mysql_top_digests", limit=20, window=window)


def _plan(case: Casebook) -> None:
    if digest := f.follower_page(case):
        case.ask("mysql_explain", digest_id=digest)


_PROM = ("prom_query_range",)
CHECKS = {
    check.name: check
    for check in (
        Check(
            "consumer_group",
            "members and lag of the consumer group that fills the inboxes, and whether it got to this video",
            1,
            ("kafka_group_describe",),
            f.ask_group,
        ),
        Check("worker_up", "whether the worker process is up", 1, _PROM, _during("service_up", f.WORKER)),
        Check(
            "arrivals",
            "rate of published videos, before and during",
            2,
            _PROM,
            _rates("produce_rate", f.TOPIC),
        ),
        Check(
            "consumption",
            "rate at which the consumer group works, before and during",
            2,
            _PROM,
            _rates("consume_rate", f.GROUP),
        ),
        Check("backlog", "how the lag developed", 1, _PROM, _during("group_lag", f.GROUP)),
        Check(
            "statements",
            "the busiest SQL statements, with rows examined, before and during",
            2,
            ("mysql_top_digests",),
            _statements,
        ),
        Check(
            "indexes",
            "indexes of the table that holds the followers",
            1,
            ("mysql_table_indexes",),
            lambda case: case.ask("mysql_table_indexes", table=f.FOLLOWERS),
        ),
        Check(
            "follower_plan",
            "execution plan of the statement that reads the followers",
            1,
            ("mysql_explain",),
            _plan,
            heavy=1,
            after="statements",
        ),
        Check(
            "changes",
            "recent changes that operators logged",
            1,
            ("change_log",),
            lambda case: case.ask("change_log", minutes=60),
        ),
    )
}


def available(case: Casebook, done: set[str]) -> list[Check]:
    """What can still be done: not done yet, its sources answer, and the budget allows it."""
    left = case.tools.budget.left()
    return [
        check
        for check in CHECKS.values()
        if check.name not in done
        and not any(case.missing(tool) for tool in check.tools)
        and check.calls <= left.calls
        and check.heavy <= left.heavy_calls
        and (check.after is None or check.after in done)
    ]
