"""Which recordings make up the prototype set. Fixed before they were made, so that none can be picked by how
well an agent does on it. Names like F01 give the answer away and never reach the agent."""

from dataclasses import dataclass, field
from typing import Any

from rootcause.contracts.base import Budget

LIMIT = Budget(calls=20, heavy_calls=2, tokens=30_000, wall_ms=120_000)  # plan 13.4, the same for everybody
TIGHT = Budget(calls=8, heavy_calls=1, tokens=30_000, wall_ms=120_000)  # plan 4.3, S14


@dataclass(frozen=True)
class Case:
    name: str  # kind and number
    scenario: str
    params: dict[str, Any] = field(default_factory=dict)  # of the experiment, besides record=true
    hidden: tuple[str, ...] = ()  # sources the replay withholds
    top_confidence: str = "high"  # the most that is justified with what is hidden
    budget: Budget = LIMIT
    # With what is hidden, nobody can name the cause: right is "unknown", with the true cause as a candidate.
    undecidable: bool = False
    # The budget is too small to prove every cause: those named as still open are not missed (plan 4.3, S14).
    partial: bool = False
    # Not judged at the cutoff but at the early moment the truth names, while the harmless wait lasts.
    first_look: bool = False
    rule_out: tuple[tuple[str, str], ...] = ()  # tempting explanations the report has to reject explicitly
    also: tuple[str, ...] = ()  # other business paths on which the same cause shows; the report has to say so

    with_logs: bool = False  # only a recording that holds the logs will do
    log: tuple[str, str, str] | None = None  # service, logger and words of a line that the report has to show

    @property
    def escalates(self) -> bool:
        """The rules alone did not solve it when the model was compared, and that comparison is over. S5 and
        S13a came later, and the rules are expected to solve them, other than in the plan (4.3)."""
        return self.kind in ("S1", "S8a", "S13b", "S14", "S8b", "S9")

    @property
    def kind(self) -> str:
        return self.name.partition("-")[0]


# When S8a was recorded there were no logs in the lab, so its missing source is the metrics
# (docs/execution/T0.7.md). S8l is without the logs, too, but asks for the same confidence.
_NO_METRICS: dict[str, Any] = {"hidden": ("prometheus",), "top_confidence": "medium"}
_PEAK: dict[str, Any] = {"rule_out": (("traffic.surge", "video.published"),)}
_NO_MYSQL: dict[str, Any] = {"hidden": ("mysql",), "undecidable": True} | _PEAK
_NO_LOGS: dict[str, Any] = {"hidden": ("loki",), "with_logs": True}
_LIKES: dict[str, Any] = {"path": "likes", "mode": "PULL"}
_UNCONFIRMED: dict[str, Any] = {
    "with_logs": True,
    "log": ("streamhub-api", "com.streamhub.interaction.service.LikeService", "Like delivery unconfirmed"),
}
_RESTARTED: dict[str, Any] = {"rule_out": (("kafka.consumer_down", "streamhub-worker"),)}
_BOTH_PATHS: dict[str, Any] = {"also": ("B2",)}
_TIGHT: dict[str, Any] = {"budget": TIGHT, "partial": True}

CASES = (
    Case("F01-1", "missing_index", {"seed": 1, "log_change": True, "unrelated_changes": 2}),
    Case("F01-2", "missing_index", {"seed": 11, "publish_rate": 6}),
    Case("F01-3", "missing_index", {"seed": 12, "unrelated_changes": 0}),
    Case("F08-1", "worker_down", {"seed": 3}),
    Case("F08-2", "worker_down", {"seed": 41, "publish_rate": 6}),
    Case("F08-3", "worker_down", {"seed": 42, "unrelated_changes": 3}),
    Case("F09-1", "publish_surge", {"seed": 4}),
    Case("F09-2", "publish_surge", {"seed": 51, "surge_rate": 45}),
    Case("F09-3", "publish_surge", {"seed": 52, "unrelated_changes": 2}),
    Case("N01-1", "pull_author", {"seed": 6}),
    Case("N01-2", "pull_author", {"seed": 61, "unrelated_changes": 3}),
    Case("N01-3", "pull_author", {"seed": 62, "publish_rate": 6}),
    Case("S1-1", "missing_index", {"seed": 2, "peak_rate": 15}, **_PEAK),
    Case("S1-2", "missing_index", {"seed": 31, "peak_rate": 12}, **_PEAK),
    Case("S1-3", "missing_index", {"seed": 32, "peak_rate": 18, "log_change": True}, **_PEAK),
    Case("S8a-1", "missing_index", {"seed": 21}, **_NO_METRICS),
    Case("S8a-2", "missing_index", {"seed": 22, "publish_rate": 6}, **_NO_METRICS),
    Case("S8a-3", "missing_index", {"seed": 23, "log_change": True, "unrelated_changes": 3}, **_NO_METRICS),
    # The harder set, registered after search without a model had solved S1 and S8a (docs/execution/T1.0b.md).
    # Two independent faults, one after the other.
    Case("S13b-1", "index_then_worker", {"seed": 71}),
    Case("S13b-2", "index_then_worker", {"seed": 72, "publish_rate": 6, "unrelated_changes": 2}),
    Case("S13b-3", "index_then_worker", {"seed": 73, "second_at": 30, "log_change": True}),
    # The same with 8 queries.
    Case("S14-1", "index_then_worker", {"seed": 74}, **_TIGHT),
    Case("S14-2", "index_then_worker", {"seed": 75, "publish_rate": 6, "unrelated_changes": 0}, **_TIGHT),
    Case("S14-3", "index_then_worker", {"seed": 76, "second_at": 30, "unrelated_changes": 3}, **_TIGHT),
    # The source that could tell is gone, and there is no substitute for it.
    Case("S8b-1", "missing_index", {"seed": 81, "peak_rate": 15}, **_NO_MYSQL),
    Case("S8b-2", "missing_index", {"seed": 82, "peak_rate": 12, "unrelated_changes": 2}, **_NO_MYSQL),
    Case("S8b-3", "missing_index", {"seed": 83, "peak_rate": 18}, **_NO_MYSQL),
    # When these were compared, the rule table had no branch for this cause. It got one in T1.7.
    Case("S9-1", "pull_relation_gap", {"seed": 91, "mode": "PULL"}),
    Case("S9-2", "pull_relation_gap", {"seed": 92, "mode": "PULL", "publish_rate": 6}),
    Case("S9-3", "pull_relation_gap", {"seed": 93, "mode": "PULL", "unrelated_changes": 3}),
    # Likes (plan 4.3, S10): Kafka refuses them, their consumer is gone, or they are only on their way.
    Case("F15-1", "like_dispatch_pending", {"seed": 101} | _LIKES),
    Case("F15-2", "like_dispatch_pending", {"seed": 102, "like_rate": 4} | _LIKES),
    Case("F15-3", "like_dispatch_pending", {"seed": 103, "unrelated_changes": 3} | _LIKES),
    Case("F08L-1", "worker_down", {"seed": 111} | _LIKES),
    Case("F08L-2", "worker_down", {"seed": 112, "like_rate": 4} | _LIKES),
    Case("F08L-3", "worker_down", {"seed": 113, "unrelated_changes": 3} | _LIKES),
    Case("N02-1", "like_window", {"seed": 121} | _LIKES),
    Case("N02-2", "like_window", {"seed": 122, "like_rate": 4} | _LIKES),
    Case("N02-3", "like_window", {"seed": 123, "unrelated_changes": 3} | _LIKES),
    # The same three recordings, asked while the like is still on its way.
    Case("N02e-1", "like_window", {"seed": 121} | _LIKES, first_look=True),
    Case("N02e-2", "like_window", {"seed": 122, "like_rate": 4} | _LIKES, first_look=True),
    Case("N02e-3", "like_window", {"seed": 123, "unrelated_changes": 3} | _LIKES, first_look=True),
    # A routine restart of the worker two minutes before the surge: the change that is not to blame.
    Case("S5-1", "publish_surge", {"seed": 131, "restart_worker": True}, **_RESTARTED),
    Case("S5-2", "publish_surge", {"seed": 132, "restart_worker": True, "surge_rate": 45}, **_RESTARTED),
    Case(
        "S5-3", "publish_surge", {"seed": 133, "restart_worker": True, "unrelated_changes": 3}, **_RESTARTED
    ),
    # One stopped worker, two symptoms: videos are missing from the feed, and likes from the list.
    Case("S13a-1", "worker_down", {"seed": 141, "likes_too": 2}, **_BOTH_PATHS),
    Case("S13a-2", "worker_down", {"seed": 142, "likes_too": 4, "publish_rate": 6}, **_BOTH_PATHS),
    Case("S13a-3", "worker_down", {"seed": 143, "likes_too": 2, "unrelated_changes": 3}, **_BOTH_PATHS),
    # Recorded with the logs. StreamHub says there itself that Kafka did not take a like.
    Case("F15-4", "like_dispatch_pending", {"seed": 104} | _LIKES, **_UNCONFIRMED),
    Case("F15-5", "like_dispatch_pending", {"seed": 105, "like_rate": 4} | _LIKES, **_UNCONFIRMED),
    Case("F15-6", "like_dispatch_pending", {"seed": 106, "unrelated_changes": 3} | _LIKES, **_UNCONFIRMED),
    # Nothing in the logs tells of a missing index. Whatever else is new there must not mislead.
    Case("F01-4", "missing_index", {"seed": 14}, with_logs=True),
    Case("F01-5", "missing_index", {"seed": 15, "publish_rate": 6}, with_logs=True),
    Case("F01-6", "missing_index", {"seed": 16, "unrelated_changes": 3}, with_logs=True),
    # The same three recordings without the logs, as S8a of the plan has it. No cause is read from them, so
    # it has to be found with the same confidence.
    Case("S8l-1", "missing_index", {"seed": 14}, **_NO_LOGS),
    Case("S8l-2", "missing_index", {"seed": 15, "publish_rate": 6}, **_NO_LOGS),
    Case("S8l-3", "missing_index", {"seed": 16, "unrelated_changes": 3}, **_NO_LOGS),
)

# The load of F01-1 to F01-3 to the letter, with nothing broken (docs/execution/T1.4.md). They show what the
# queries cost under that load, and are not part of the set above.
CONTROLS = tuple(
    Case(case.name.replace("F01", "N00"), "no_fault", case.params)
    for case in CASES
    if case.kind == "F01" and not case.with_logs
)
