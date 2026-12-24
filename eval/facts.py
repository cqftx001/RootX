"""What the cited evidence shows, worked out from the tool results. The agent's skills, thresholds and
summaries are not used: a mistake in them must not be able to confirm itself."""

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from fractions import Fraction
from statistics import fmean
from typing import Any

from rootcause.contracts.base import TimeWindow
from rootcause.contracts.incident import Incident
from rootcause.tools import models as m

GROUP, TOPIC, WORKER = "streamhub-feed-fanout", "video.published", "streamhub-worker"
FOLLOW_GROUP = "streamhub-feed-follow"
LIKE_GROUP = "streamhub-like-write-behind"
LATE = timedelta(seconds=10)  # for a like, as the lab has it
FOLLOWER_PAGE = (  # of the fan-out
    "SELECT `follower_id` FROM `user_follow` WHERE `followee_id` = ?"
    " AND `follower_id` > ? ORDER BY `follower_id` LIMIT ?"
)


@dataclass(frozen=True)
class Fact:
    """A successful call that the oracle has repeated on the recording."""

    tool: str
    args: Any
    data: Any
    observed_at: datetime
    complete: bool = True


@dataclass(frozen=True)
class Needs:
    """What a statement asks of an index, worked out apart from the diagnosis."""

    table: str
    leading: frozenset[str]  # an index that begins with any of these is of use
    columns: tuple[str, ...]  # what an index made for it begins with, as far as the statement tells

    def lacks(self, indexes: Iterable[list[str]]) -> bool | None:
        if self.leading & {columns[0] for columns in indexes}:
            return False
        return True if self.columns else None


def needs(statement: str) -> Needs | None:
    """Read word by word. None: not one table and conditions that all have to hold."""
    words = statement.split()
    if words.count("SELECT") != 1 or "WHERE" not in words:
        return None
    where = words.index("WHERE")
    if words[0] != "SELECT" or words[where - 2] != "FROM":
        return None
    equal, ranges, order = [], [], []
    rest = ["AND", *words[where + 1 :]]
    while rest and rest[0] == "AND":
        column, sign, value = (*rest[1:4], "", "", "")[:3]
        if (sign, value) in (("=", "?"), ("IN", "(...)")):
            equal.append(_plain(column))
        elif sign in ("<", "<=", ">", ">=") and value == "?":
            ranges.append(_plain(column))
        else:
            return None
        rest = rest[4:]
    if rest[:2] == ["ORDER", "BY"]:
        end = rest.index("LIMIT") if "LIMIT" in rest else len(rest)
        for item in " ".join(rest[2:end]).split(" , "):
            column, *direction = item.split()
            if direction not in ([], ["ASC"], ["DESC"]):
                return None
            order.append(_plain(column))
        rest = rest[end:]
        # A name given in the list of what is read hides the column of that name.
        named = [
            words[i - 1] for i in range(3, where - 1) if words[i] in (",", "FROM") and words[i - 2] != ","
        ]
        if {_plain(n).lower() for n in named} & {n.lower() for n in order}:
            return None
    if rest and (rest[0] != "LIMIT" or set("".join(rest[1:])) - set("?,")):
        return None
    if not all(name.isidentifier() for name in (*equal, *ranges, *order)):
        return None
    next_one = {0: order, 1: ranges}.get(len(set(ranges)), [])  # between two ranges nobody can tell
    columns = tuple(dict.fromkeys([*equal, *next_one]))
    return Needs(_plain(words[where - 1]), frozenset(equal or ranges or order[:1]), columns)


def _plain(word: str) -> str:
    return word.strip("`") if word.startswith("`") else word.lower()


@dataclass(frozen=True)
class Grown:
    """One statement before and during the incident."""

    before: m.DigestStat
    during: m.DigestStat

    @property
    def rows(self) -> tuple[float, float]:
        return tuple(row.rows_examined / row.executions for row in (self.before, self.during))

    @property
    def ms(self) -> tuple[float, float]:
        return tuple(row.total_ms / row.executions for row in (self.before, self.during))

    @property
    def slow(self) -> bool:
        """Ten times the rows of each execution, counting less than one as one, and at least twice the time.
        Rows are compared as whole numbers: a quotient may miss the limit by a hair."""
        old, new = self.before, self.during
        rows = max(old.rows_examined, old.executions) * new.executions
        return (
            new.rows_examined * old.executions >= 10 * rows
            and self.ms[1] >= 2 * self.ms[0]
            and self.ms[1] > 0
        )


@dataclass(frozen=True)
class Shown:
    """An anomaly as the samples show it: first seen at ``at``, and begun after ``after``."""

    metric: str
    target: str
    at: datetime
    after: datetime | None
    until: datetime | None  # None: to the end of the window


type Line = tuple[str, str, str, str, str | None]  # service, level, logger, pattern, exception


@dataclass(frozen=True)
class Logged:
    before: int
    during: int
    at_least: bool
    first_at: datetime


class Facts:
    """The facts behind some evidence ids, seen from one incident."""

    def __init__(
        self, facts: Iterable[Fact], incident: Incident, as_of: datetime, statements: dict[str, str]
    ) -> None:
        self._facts = list(facts)
        self._as_of = as_of
        self._incident = incident
        self._statements = statements

    def of(self, tool: str, **args: object) -> list[Any]:
        """States, as seen during the incident. What was true before it does not explain it."""
        return [data for data, _ in self.seen(tool, **args)]

    def seen(self, tool: str, **args: object) -> list[tuple[Any, datetime]]:
        return [
            (f.data, f.observed_at)
            for f in self._facts
            if f.tool == tool
            and f.observed_at >= self._incident.window.start
            and all(getattr(f.args, name) == value for name, value in args.items())
        ]

    def values(self, metric: str, target: str, window: TimeWindow) -> list[float]:
        """In the order of time, each instant once, however the window was split over the evidence."""
        samples = {
            sample.at: sample.value
            for f in self._facts
            if f.tool == "prom_query_range"
            and (f.args.metric, f.args.target) == (metric, target)
            and _within(f.args.window, window)
            for sample in f.data.samples
        }
        return [samples[at] for at in sorted(samples)]

    def before(self, metric: str, target: str) -> list[float]:
        return self.values(metric, target, self._incident.baseline)

    def during(self, metric: str, target: str) -> list[float]:
        return self.values(metric, target, self._incident.window)

    def lately(self, metric: str, target: str) -> list[float]:
        """The samples of the last ten seconds of the window, the latest one first. Nothing, unless every one
        of them is there."""
        samples = {
            sample.at: sample.value
            for f in self._facts
            if f.tool == "prom_query_range" and (f.args.metric, f.args.target) == (metric, target)
            for sample in f.data.samples
        }
        window, step = self._incident.window, timedelta(seconds=m.METRIC_GRID)
        end = max((at for at in samples if at <= window.end), default=window.start)
        wanted = [end - step * i for i in range(LATE // step + 1)]
        there = window.end - end < step and all(at in samples and at >= window.start for at in wanted)
        return [samples[at] for at in wanted] if there else []

    def anomalies(self, known: "Facts") -> list[Shown]:
        """For each metric every time that it was abnormal for ten seconds or more, during the incident or
        into it. What is normal is taken from ``known``, all that the run has seen."""
        metrics = {(f.args.metric, f.args.target) for f in self._facts if f.tool == "prom_query_range"}
        return [shown for metric, target in sorted(metrics) for shown in self._lasting(metric, target, known)]

    def samples(self, metric: str, target: str) -> dict[datetime, float]:
        """Before and during the incident."""
        return {
            sample.at: sample.value
            for f in self._facts
            if f.tool == "prom_query_range" and (f.args.metric, f.args.target) == (metric, target)
            for sample in f.data.samples
            if sample.at <= self._incident.window.end
        }

    def ends_at(self, at: datetime) -> bool:
        """Whether there is no later sample that is missing."""
        return self._incident.window.end - at < timedelta(seconds=m.METRIC_GRID)

    @property
    def samples_before(self) -> int:
        return len(m.grid(self._incident.baseline, m.METRIC_GRID))

    @property
    def compared_from(self) -> datetime:
        return self._incident.baseline.start

    def usual(self, metric: str, target: str) -> list[float]:
        """What was normal. Nothing, if a fifth of the samples is missing: a few do not show it."""
        found = self.before(metric, target)
        whole = m.grid(self._incident.baseline, m.METRIC_GRID)
        return found if len(found) >= 0.8 * len(whole) else []

    @property
    def changes(self) -> list[m.Change]:
        """The newest first, as they were logged."""
        logs = [f.data.changes for f in self._facts if f.tool == "change_log"]
        return max(logs, key=len, default=[])

    def _lasting(self, metric: str, target: str, known: "Facts") -> Iterator[Shown]:
        usual, arrivals = known.usual(metric, target), known.usual("produce_rate", TOPIC)
        limits = {
            "service_up": lambda v: v == 0,
            "group_members": lambda v: v == 0,
            "produce_rate": lambda v: bool(usual) and v >= 1.3 * fmean(usual) > 0,
            "consume_rate": lambda v: bool(usual) and v < 0.8 * fmean(usual),
            "group_lag": (lambda v: v > 0)
            if target == LIKE_GROUP
            else (lambda v: bool(arrivals) and v >= 5 * fmean(arrivals) > 0),
        }
        wrong = limits[metric]
        samples = {
            sample.at: sample.value
            for f in self._facts
            if f.tool == "prom_query_range" and (f.args.metric, f.args.target) == (metric, target)
            for sample in f.data.samples
            if sample.at <= self._incident.window.end
        }
        window, step = self._incident.window, timedelta(seconds=m.METRIC_GRID)
        # A scrape is up to five seconds old, and a rate is the average of thirty more.
        blur = timedelta(seconds=35 if metric.endswith("_rate") else 5)
        fine: datetime | None = None
        run: list[datetime] = []
        for at in [*sorted(samples), None]:
            goes_on = at is not None and wrong(samples[at]) and (not run or at - run[-1] <= step)
            if run and not goes_on:  # recovered, unknown for a while, or the last sample
                if run[-1] - run[0] >= LATE and run[-1] >= window.start:
                    until = run[-1] if window.end - run[-1] >= step else None
                    yield Shown(metric, target, run[0], fine and fine - blur, until)
                run = []
            if at is not None:
                if wrong(samples[at]):
                    run.append(at)
                else:
                    fine = at

    @property
    def looked_lately(self) -> bool:
        """At the like. An older look does not show that it is still missing."""
        seen = [at for _, at in self.complaint_seen("get_like_consistency")]
        return bool(seen) and self._as_of - max(seen) < LATE

    def last(self, metric: str, target: str) -> float | None:
        """The value at the end of the window. None if that very sample is missing."""
        end = self._incident.window.end
        ends = [
            f.data.samples[-1].value
            for f in self._facts
            if f.tool == "prom_query_range"
            and (f.args.metric, f.args.target) == (metric, target)
            and f.data.samples
            and timedelta(0) <= end - f.data.samples[-1].at < timedelta(seconds=m.METRIC_GRID)
        ]
        return ends[-1] if ends else None

    def ratio(self, metric: str, target: str) -> float | None:
        """Average rate of the incident compared with before. None: one of the two is not in evidence."""
        before, during = self.before(metric, target), self.during(metric, target)
        return fmean(during) / fmean(before) if before and during and fmean(before) else None

    def rows_per_page(self, window: TimeWindow) -> dict[str, tuple[int, Fraction]]:
        """By digest: executions and rows for each. From the evidence that saw most, if there are several."""
        rows = sorted(
            (row.executions, row.rows_examined, row.digest_id)
            for f in self._facts
            if f.tool == "mysql_top_digests" and f.args.window and _within(f.args.window, window)
            for row in f.data.digests
            if row.statement == FOLLOWER_PAGE and row.executions
        )
        return {digest: (executions, Fraction(examined, executions)) for executions, examined, digest in rows}

    def grown(self) -> dict[str, Grown]:
        """By digest, for what ran both before and during."""
        before, during = (self._costs(w) for w in (self._incident.baseline, self._incident.window))
        return {digest: Grown(before[digest], now) for digest, now in during.items() if digest in before}

    def _costs(self, window: TimeWindow) -> dict[str, m.DigestStat]:
        """From the evidence that saw most, if there are several."""
        seen = [
            row
            for f in self._facts
            if f.tool == "mysql_top_digests" and f.args.window and _within(f.args.window, window)
            for row in f.data.digests
            if row.executions
        ]
        return {row.digest_id: row for row in sorted(seen, key=lambda r: (r.executions, r.rows_examined))}

    def logged(self) -> dict[Line, Logged]:
        """The warnings and errors that are new or came three times as often as before, by what they say.
        Only of the services whose usual lines are all known: otherwise nobody can call one new."""
        spans = (self._incident.baseline, self._incident.window)
        found: dict[Line, Logged] = {}
        for service in {f.args.service for f in self._facts if f.tool == "loki_query_range"}:
            sides = [
                next(
                    (
                        f
                        for f in self._facts
                        if f.tool == "loki_query_range" and (f.args.service, f.args.window) == (service, span)
                    ),
                    None,
                )
                for span in spans
            ]
            if None in sides or not sides[0].complete:
                continue
            times: list[dict[Line, list[datetime]]] = [{}, {}]
            for side, fact in zip(times, sides, strict=True):
                for line in fact.data.lines:
                    key = (service, line.level, line.logger, line.pattern, line.exception)
                    side.setdefault(key, []).append(line.at)
            usual, now = times
            seconds = [Fraction((span.end - span.start) / timedelta(microseconds=1)) for span in spans]
            for key, seen in now.items():
                before = len(usual.get(key, ()))
                if len(seen) / seconds[1] >= 3 * before / seconds[0]:
                    found[key] = Logged(before, len(seen), not sides[1].complete, min(seen))
        return found

    def cut_logs(self) -> set[str]:
        """The services of which not every line is known."""
        return {f.args.service for f in self._facts if f.tool == "loki_query_range" and not f.complete}

    def page_growth(self) -> Fraction | None:
        """Of one and the same statement: variants of it may differ in cost without anything being wrong."""
        before = self.rows_per_page(self._incident.baseline)
        during = self.rows_per_page(self._incident.window)
        busiest = max(during, key=lambda digest: (during[digest][0], digest), default="")
        usual = before.get(busiest, (0, Fraction(0)))[1]
        return during[busiest][1] / usual if usual else None

    def page_plans(self) -> list[m.TableAccess]:
        """How MySQL reads user_follow for the follower page. Other statements read that table, too."""
        return [
            access
            for plan in self.of("mysql_explain")
            if self._statements.get(plan.digest_id) == FOLLOWER_PAGE
            for access in plan.accesses
            if access.table == "user_follow"
        ]

    @property
    def asks_for_newest(self) -> bool:
        context = self._incident.context
        return context.refresh is True and context.cursor is None

    @property
    def author_id(self) -> str:
        return self._incident.subject.author_id

    @property
    def video_id(self) -> str:
        return self._incident.subject.video_id

    @property
    def viewer_id(self) -> str:
        return self._incident.subject.viewer_id

    def about_complaint(self, tool: str) -> list[Any]:
        return [data for data, _ in self.complaint_seen(tool)]

    def complaint_seen(self, tool: str) -> list[tuple[Any, datetime]]:
        """What the tool said about the very objects of the complaint, and when."""
        subject = self._incident.subject
        names = {"viewer_id", "author_id", "video_id"}
        return [
            (f.data, f.observed_at)
            for f in self._facts
            if f.tool == tool
            and f.observed_at >= self._incident.window.start
            and all(
                getattr(f.args, n) == getattr(subject, n) for n in names & type(f.args).model_fields.keys()
            )
        ]


def _within(inner: TimeWindow, outer: TimeWindow) -> bool:
    return outer.start <= inner.start and inner.end <= outer.end


type Check = Callable[[Facts], bool]


def _at_least(value: float | Fraction | None, limit: float) -> bool:
    return value is not None and value >= limit


def _below(value: float | Fraction | None, limit: float) -> bool:
    return value is not None and value < limit


def _followers_have_index(f: Facts) -> list[bool]:
    """For each time that somebody looked. The name says nothing: the index has to begin with the author."""
    found = f.of("mysql_table_indexes", table="user_follow")
    return [any(columns[0] == "followee_id" for columns in d.indexes.values()) for d in found]


def _index_is_gone(f: Facts) -> bool:
    return not all(_followers_have_index(f))


def _no_index_is_gone(f: Facts) -> bool:
    found = _followers_have_index(f)
    return bool(found) and all(found)


def _page_avoids_index(f: Facts) -> bool:
    """MySQL reads the table by something else than an index that begins with the author."""
    plans = f.page_plans()
    good = {
        name
        for d in f.of("mysql_table_indexes", table="user_follow")
        for name, columns in d.indexes.items()
        if columns[0] == "followee_id"
    }
    return bool(plans) and all(access.key not in {*good, "idx_followers"} for access in plans)


def _group_has_members(f: Facts) -> bool:
    return any(d.members for d in f.of("kafka_group_describe", group=GROUP))


def _video_waits(f: Facts) -> bool:
    """A long queue alone does not show that this video is in it."""
    states = _about_the_video(f)
    return bool(states) and all(_in_queue(d) for d in states)


def _video_waits_for_nobody(f: Facts) -> bool:
    return _video_waits(f) and any(d.members == 0 for d in _about_the_video(f))


def _about_the_video(f: Facts) -> list[Any]:
    videos = f.about_complaint("get_video_state")
    if any(video.dispatch_pending or not _is_visible(f, video) for video in videos):
        return []
    times = {video.published_at for video in videos if video.published_at}
    return [
        d for at in times for d in f.of("kafka_group_describe", group=GROUP, video_id=f.video_id, since=at)
    ]


def _follow_is_through(f: Facts) -> bool:
    """It was sent, is not in the queue, the set still lacks the author after that, and the follow still holds
    after that."""
    follows = f.about_complaint("check_follow_relation")
    if not follows or any(not d.following or d.events_unsent != 0 for d in follows):
        return False
    pair = {"viewer_id": f.viewer_id, "author_id": f.author_id}
    states = [
        seen
        for follow in follows
        for seen in f.seen("kafka_group_describe", group=FOLLOW_GROUP, since=follow.since, **pair)
    ]
    if not states or not all(_out_of_queue(d) for d, _ in states):
        return False
    sets = f.complaint_seen("check_pull_follow")
    if not sets:
        return False
    last, read_at = max(sets, key=lambda seen: seen[1])
    holds_at = max(at for _, at in f.complaint_seen("check_follow_relation"))
    return not last.present and min(at for _, at in states) <= read_at <= holds_at


def _where(d: Any) -> tuple[int, int, int, int] | None:
    """The offset the group reads next, the span the event was sent in, and the end of the log. None: old
    messages have expired, and the event may be one of them."""
    p = next(p for p in d.partitions if p.partition == d.event.partition)
    if p.start and p.start == d.event.first:
        return None
    return max(p.start, p.committed or 0), d.event.first, d.event.later, p.end


def _in_queue(d: Any) -> bool:
    where = _where(d)
    return where is not None and where[0] <= where[1] < where[2]


def _out_of_queue(d: Any) -> bool:
    if (where := _where(d)) is None:
        return False
    reads, first, later, end = where
    return reads >= end or first < later <= reads


def _ends_at_zero(metric: str, target: str) -> Check:
    """At the end of the window: down at some point is not down now."""
    return lambda f: f.last(metric, target) == 0


def _lag_grows(f: Facts) -> bool:
    """By five seconds of normal traffic at least, as the lab demands of a surge."""
    lag, normal = f.during("group_lag", GROUP), f.before("produce_rate", TOPIC)
    if not lag or not normal:
        return False
    # Without the time before, the start of the incident has to do.
    return max(lag) - max(f.before("group_lag", GROUP) or lag[:1]) >= 5 * fmean(normal)


def _consumes_less(f: Facts) -> bool:
    ratio = f.ratio("consume_rate", GROUP)
    return ratio is not None and 0 < ratio < 1


def _consumes_less_or_nothing(f: Facts) -> bool:
    """For a short window, a consumer that is stuck in one slow query shows as nothing at all."""
    return _below(f.ratio("consume_rate", GROUP), 1)


def _mode_is_pull(f: Facts) -> bool:
    return any(
        d.stored_mode == "PULL" and d.cached_mode in (None, "PULL")  # the worker acts on the cached one
        for d in f.about_complaint("get_fanout_mode")
    )


def _video_is_out(f: Facts) -> bool:
    """And the page asked for would show it. An outbox keeps the entry of a deleted video for a while."""
    return f.asks_for_newest and any(_is_visible(f, d) for d in f.about_complaint("get_video_state"))


def _is_visible(f: Facts, d: Any) -> bool:
    return d.exists and d.status == "PUBLISHED" and d.deleted_at is None and d.author_id == f.author_id


def _shows(tool: str, field: str, value: bool = True) -> Check:
    return lambda f: any(getattr(d, field) is value for d in f.about_complaint(tool))


@dataclass(frozen=True)
class Rules:
    """``accepted``: any one of these sets confirms the cause. ``excludes``: what rules out its look-alikes.
    The names say which tool shows it, as in the ground truth of the lab."""

    accepted: tuple[dict[str, Check], ...]
    excludes: tuple[dict[str, Check], ...] = ()


_GROWTH = "mysql_top_digests"
_WAITING_VIDEO: dict[str, Check] = {"kafka_group_describe": _video_waits}
RULES: dict[str, Rules] = {
    "mysql.missing_index": Rules(
        accepted=(
            {"mysql_table_indexes": _index_is_gone, "mysql_explain": _page_avoids_index} | _WAITING_VIDEO,
            {"mysql_table_indexes": _index_is_gone, _GROWTH: lambda f: _at_least(f.page_growth(), 10)}
            | _WAITING_VIDEO,
        ),
        excludes=(
            {"kafka_group_describe": _group_has_members},
            {"prom_query_range:consume_rate": _consumes_less},
        ),
    ),
    "kafka.consumer_down": Rules(
        accepted=(
            {
                "kafka_group_describe": _video_waits_for_nobody,
                "prom_query_range:service_up": _ends_at_zero("service_up", WORKER),
            },
        ),
        excludes=({"prom_query_range:produce_rate": lambda f: _below(f.ratio("produce_rate", TOPIC), 1.5)},),
    ),
    "traffic.surge": Rules(
        accepted=(
            {
                "prom_query_range:produce_rate": lambda f: _at_least(f.ratio("produce_rate", TOPIC), 2),
                "prom_query_range:consume_rate": lambda f: _at_least(f.ratio("consume_rate", GROUP), 1),
                "prom_query_range:group_lag": _lag_grows,
            }
            | _WAITING_VIDEO,
        ),
        excludes=(
            {"mysql_table_indexes": _no_index_is_gone},
            {_GROWTH: lambda f: _below(f.page_growth(), 2)},
            {"kafka_group_describe": _group_has_members},
        ),
    ),
    # The author's video waits in the outbox, and the fan's set does not lead there.
    "feed.pull_relation_gap": Rules(
        accepted=(
            {
                "get_fanout_mode": _mode_is_pull,
                "check_follow_relation": _shows("check_follow_relation", "following"),
                "check_pull_follow": _shows("check_pull_follow", "present", False),
                "check_inbox_membership": _shows("check_inbox_membership", "present", False),
                "get_video_state": _video_is_out,
                "check_outbox_membership": _shows("check_outbox_membership", "present"),
                "kafka_group_describe": _follow_is_through,
            },
        ),
    ),
}
# The PULL author of N01: the video is where a PULL fan gets it from. The empty inbox alone proves nothing.
NORMAL = Rules(
    accepted=(
        {
            "get_fanout_mode": _mode_is_pull,
            "check_follow_relation": _shows("check_follow_relation", "following"),
            "check_pull_follow": _shows("check_pull_follow", "present"),
            "check_outbox_membership": _shows("check_outbox_membership", "present"),
        },
    )
)


# A PUSH author whose video is where it belongs, too.
DELIVERED = Rules(
    accepted=(
        {
            "get_video_state": _video_is_out,
            "check_follow_relation": _shows("check_follow_relation", "following"),
            "check_inbox_membership": _shows("check_inbox_membership", "present"),
        },
    )
)


def _like(**wanted: bool) -> Check:
    """Of the user who complains. A shard that is not loaded shows nothing."""
    return lambda f: any(
        all(getattr(d, name) is value for name, value in wanted.items())
        for d in f.about_complaint("get_like_consistency")
    )


def _likes_agree(f: Facts) -> bool:
    """The like of the user is stored, and so is every other one that can be compared."""
    return any(
        d.viewer_cached is not False  # None: their shard is not loaded, and the list is read from MySQL
        and d.viewer_stored is True
        and d.cached == d.stored_in_loaded
        and d.stored == d.counter
        for d in f.about_complaint("get_like_consistency")
    )


def _none_waits_to_be_sent(f: Facts) -> bool:
    """An earlier like that was withdrawn since does not count as none: how the latest fared is not known."""
    return any(d.viewer_waits is False for d in f.about_complaint("get_compensation_status"))


def _waiting_since(f: Facts, d: Any) -> datetime | None:
    """Unless MySQL knows of a later change by this user: then what waits was withdrawn in between."""
    stored = [s.viewer_stored_at for s in f.about_complaint("get_like_consistency")]
    if d.viewer_since and any(at and at >= d.viewer_since for at in stored):
        return None
    return d.viewer_since


def _waits_to_be_sent(late: bool) -> Check:
    """For longer than a like may take, or not."""

    def check(f: Facts) -> bool:
        seen = f.complaint_seen("get_compensation_status")
        since = [(at, _waiting_since(f, d)) for d, at in seen if d.viewer_waits is not None]
        return any((at - oldest >= LATE if oldest else False) is late for at, oldest in since)

    return check


def _lasts(metric: str, target: str, at_zero: bool, lasts: bool = True) -> Check:
    """Whether all samples of the last ten seconds are zero, or above. Missing ones show neither."""

    def check(f: Facts) -> bool:
        found = f.lately(metric, target)
        return bool(found) and all((value == 0) is at_zero for value in found) is lasts

    return check


def _ends(metric: str, target: str, at_zero: bool) -> Check:
    """What the last sample says, which stands for the present."""

    def check(f: Facts) -> bool:
        found = f.lately(metric, target)
        return bool(found) and (found[0] == 0) is at_zero

    return check


def _likes_pile_up(f: Facts) -> bool:
    groups = f.of("kafka_group_describe", group=LIKE_GROUP)
    return any(d.members == 0 and sum(p.lag for p in d.partitions) for d in groups)


def _writer_keeps_up(f: Facts) -> bool:
    groups = f.of("kafka_group_describe", group=LIKE_GROUP)
    return any(d.members and not sum(p.lag for p in d.partitions) for d in groups)


_waits = _like(viewer_cached=True, viewer_stored=False)


def _still_waits(f: Facts) -> bool:
    return _waits(f) and f.looked_lately


_WAITS = {"get_like_consistency": _still_waits}


LIKE_RULES: dict[str, Rules] = {
    "kafka.consumer_down": Rules(
        accepted=tuple(
            _WAITS | shown | {"prom_query_range:service_up": _lasts("service_up", WORKER, at_zero=True)}
            for shown in (
                {"kafka_group_describe": _likes_pile_up},
                {
                    "prom_query_range:group_members": _ends("group_members", LIKE_GROUP, at_zero=True),
                    "prom_query_range:group_lag": _ends("group_lag", LIKE_GROUP, at_zero=False),
                },
            )
        ),
        excludes=({"get_compensation_status": _none_waits_to_be_sent},),
    ),
    "like.dispatch_pending": Rules(
        accepted=(_WAITS | {"get_compensation_status": _waits_to_be_sent(late=True)},),
        excludes=({"kafka_group_describe": _writer_keeps_up},),
    ),
}


@dataclass(frozen=True)
class Path:
    """What counts as proof on one business path: by cause, and by verdict for those without a cause."""

    name: str
    causes: dict[str, Rules]
    verdicts: dict[str, Rules]


PATHS = {
    "feed_missing": Path("B1", RULES, {"normal": Rules(accepted=NORMAL.accepted + DELIVERED.accepted)}),
    "like_gap": Path(
        "B2",
        LIKE_RULES,
        {
            "normal": Rules(
                accepted=({"get_like_consistency": _likes_agree, "get_video_state": _video_is_out},)
            ),
            # Waiting is only harmless once somebody has looked for what would make it last.
            "observing": Rules(
                accepted=tuple(
                    {
                        "get_like_consistency": _still_waits,
                        "get_compensation_status": _waits_to_be_sent(late=False),
                        "prom_query_range:service_up": _lasts("service_up", WORKER, True, lasts=False),
                        "prom_query_range:group_lag": _lasts("group_lag", LIKE_GROUP, False, lasts=False),
                    }
                    | group
                    for group in (
                        {
                            "kafka_group_describe": lambda f: bool(
                                f.of("kafka_group_describe", group=LIKE_GROUP)
                            )
                        },
                        {
                            "prom_query_range:group_members": lambda f: bool(
                                f.lately("group_members", LIKE_GROUP)
                            )
                        },
                    )
                )
            ),
        },
    ),
}
# The only kind of change that explains a cause, by service and kind. All other entries are noise.
CHANGES = {"mysql.missing_index": ("mysql", "schema")}


def only_unrelated_changes(kind: str, facts: Facts) -> bool:
    """The claim leans on the change log, but no entry in there has anything to do with it."""
    entries = [(change.service, change.kind) for change in facts.changes]  # also from an earlier look
    return bool(entries) and CHANGES.get(kind) not in entries


def _restart_did_no_harm(f: Facts) -> bool:
    """The restart is in the log, from before all that is compared, and a rate is the average of 30 seconds on
    top of a scrape. After it the group had members, kept up with what arrived and had no backlog, and it did
    not become slower when the trouble began."""
    entries = [change.at for change in f.changes if (change.service, change.kind) == (WORKER, "restart")]
    arrived, consumed = f.usual("produce_rate", TOPIC), f.usual("consume_rate", GROUP)
    if not entries or not arrived or not consumed or not _group_has_members(f):
        return False
    kept_up = fmean(consumed) >= 0.8 * fmean(arrived) > 0
    queued = f.before("group_lag", GROUP)
    whole = len(queued) == f.samples_before  # the peak may be in the one that is missing
    short = whole and max(queued) < 5 * fmean(arrived)
    settled = max(entries) + timedelta(seconds=35) <= f.compared_from
    return settled and kept_up and short and _at_least(f.ratio("consume_rate", GROUP), 1)


# What a report has to cite to reject an explanation that fits at first sight.
REFUTES: dict[tuple[str, str], Check] = {
    ("traffic.surge", TOPIC): _consumes_less_or_nothing,
    ("kafka.consumer_down", WORKER): _restart_did_no_harm,
}


def _stops_with_the_worker(group: str) -> Check:
    """The group had members until the worker stopped and has none at the end, and its queue is longer than
    it ever was around the stop. A group that had been without anybody before has another trouble."""

    def check(f: Facts) -> bool:
        up, members, lag = (
            f.samples(metric, target)
            for metric, target in (("service_up", WORKER), ("group_members", group), ("group_lag", group))
        )
        alive = [at for at in up if up[at]]
        if not alive or not members or not lag:
            return False
        step, end = timedelta(seconds=m.METRIC_GRID), max(up)
        then, gone = max(alive) - step, [at for at in up if at > max(alive)]
        if not gone:
            return False
        after = min(gone) + step  # every metric is scraped apart: this one is surely from after the stop
        if any(at not in lag for at in (min(gone), after, end)) or any(
            at not in members for at in (then, end)
        ):
            return False
        grown = lag[end] > max(value for at, value in lag.items() if then <= at <= after)
        return f.ends_at(end) and members[then] > 0 == members[end] and grown

    return check


# By business path: what shows that the stopped worker keeps something waiting there, too.
SUFFERS: dict[str, Check] = {
    "B1": _stops_with_the_worker(GROUP),
    "B2": _stops_with_the_worker(LIKE_GROUP),
}


def confirmed(rules: Rules, facts: Facts) -> bool:
    return any(all(check(facts) for check in checks.values()) for checks in rules.accepted)


def excluded(rules: Rules, facts: Facts) -> int:
    return sum(all(check(facts) for check in checks.values()) for checks in rules.excludes)
