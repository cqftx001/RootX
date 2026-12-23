"""Decides whether the evidence at hand confirms a cause (K10 of the plan). Reads, never asks. Every strategy
has to pass it, whoever came up with the hypothesis."""

from dataclasses import dataclass
from typing import Literal

from rootcause.diagnosis import facts as f
from rootcause.diagnosis.casebook import Casebook


@dataclass(frozen=True)
class Hypothesis:
    type: str
    target: str
    title: str
    # Without all of these there is no confirmation.
    needs: tuple[tuple[str, f.Judge], ...]
    # They tell it from the other causes of the same symptom. While one is unknown, confidence is not high.
    distinguishes: tuple[tuple[str, f.Judge], ...]
    # One of them is enough to give it up.
    refuted_by: tuple[tuple[str, f.Judge], ...]


HYPOTHESES = {
    h.type: h
    for h in (
        Hypothesis(
            "mysql.missing_index",
            "user_follow.idx_followers",
            "查询粉丝的索引缺失，分发消费变慢",
            needs=(
                ("undelivered", f.undelivered),
                ("index_missing", f.index_missing),
                ("page_degraded", f.page_degraded),
            ),
            distinguishes=(
                ("consumer_checked", f.consumer_checked),
                ("consumption_fell", f.consumption_fell),
                ("page_avoids_index", f.page_avoids_index),
            ),
            refuted_by=(
                ("index_present", lambda case: _negated(f.index_missing(case))),
                ("page_unchanged", f.page_unchanged),
                ("consumption_held", f.consumption_held),
                ("waits_in_outbox", f.waits_in_outbox),
            ),
        ),
        Hypothesis(
            "kafka.consumer_down",
            "streamhub-worker",
            "分发消费组没有成员，worker 已停止",
            needs=(
                ("undelivered", f.undelivered),
                ("consumer_gone", f.consumer_gone),
                (
                    "worker_stopped",
                    f.worker_stopped,
                ),  # or it runs, but cannot join
            ),
            distinguishes=(),
            refuted_by=(
                ("consumer_present", lambda case: _negated(f.consumer_gone(case))),
                ("waits_in_outbox", f.waits_in_outbox),
            ),
        ),
        Hypothesis(
            "traffic.surge",
            "video.published",
            "发布量突增，超过分发消费能力",
            needs=(
                ("undelivered", f.undelivered),
                ("arrivals_surged", f.arrivals_surged),
                ("consumption_held", f.consumption_held),
                ("backlog_grew", f.backlog_grew),
            ),
            distinguishes=(),
            refuted_by=(
                ("arrivals_normal", lambda case: _negated(f.arrivals_rose(case))),
                ("consumption_fell", f.consumption_fell),
                ("consumer_gone", f.consumer_gone),
                ("waits_in_outbox", f.waits_in_outbox),
            ),
        ),
        Hypothesis(
            "feed.pull_relation_gap",
            "pull_follow",
            "粉丝仍关注 PULL 作者，但拉取集合里缺少这个作者",
            needs=(
                ("entitled", f.entitled),
                ("asked_for_newest", f.asked_for_newest),
                ("author_pulls", f.author_pulls),
                ("in_outbox", f.in_outbox),
                ("pull_entry_missing", f.pull_entry_missing),
                ("not_in_inbox", f.not_in_inbox),
            ),
            distinguishes=(),
            refuted_by=(
                ("author_pushes", lambda case: _negated(f.author_pulls(case))),
                ("pull_entry_present", lambda case: _negated(f.pull_entry_missing(case))),
                ("in_inbox", lambda case: _negated(f.not_in_inbox(case))),
            ),
        ),
    )
}


def _negated(fact: f.Fact) -> f.Fact:
    return f.Fact(None if fact.holds is None else not fact.holds, fact.evidence_ids)


@dataclass(frozen=True)
class Verdict:
    status: Literal["confirmed", "refuted", "open"]
    confidence: Literal["high", "medium"]
    evidence_ids: tuple[str, ...]  # for or against, depending on the status
    unknown: tuple[str, ...]  # facts nobody has established
    needed: tuple[str, ...] = ()  # those of them without which it cannot be confirmed


def verify(kind: str, case: Casebook) -> Verdict:
    hypothesis = HYPOTHESES[kind]
    against = [fact for _, judge in hypothesis.refuted_by if (fact := judge(case)).holds]
    if against:
        return Verdict("refuted", "high", _ids(against), ())
    needs = [(name, judge(case)) for name, judge in hypothesis.needs]
    apart = [(name, judge(case)) for name, judge in hypothesis.distinguishes]
    unknown = tuple(name for name, fact in (*needs, *apart) if fact.holds is None)
    confirmed = all(fact.holds for _, fact in needs) and not any(fact.holds is False for _, fact in apart)
    sure = all(fact.holds for _, fact in apart)
    holding = [fact for _, fact in (*needs, *apart) if fact.holds]
    status: Literal["confirmed", "open"] = "confirmed" if confirmed else "open"
    needed = tuple(name for name, fact in needs if fact.holds is None)
    return Verdict(status, "high" if sure else "medium", _ids(holding), unknown, needed)


def _ids(facts: list[f.Fact]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(i for fact in facts for i in fact.evidence_ids))
