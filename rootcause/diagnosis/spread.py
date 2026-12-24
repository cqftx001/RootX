"""Where else a stopped worker shows. It runs the consumers of all business paths, so its end is one cause,
however many symptoms it has. Asked once the cause is confirmed: this explains it, and never confirms it."""

from dataclasses import dataclass

from rootcause.diagnosis import facts as f
from rootcause.diagnosis import likes
from rootcause.diagnosis.casebook import Casebook


@dataclass(frozen=True)
class Other:
    path: str  # of the plan
    group: str
    text: str
    unit: str


OTHERS = {
    "feed_missing": Other("B2", likes.GROUP, "点赞落库", "点赞消息"),
    "like_gap": Other("B1", f.GROUP, "关注流投递", "作品的分发消息"),
}


def gather(case: Casebook) -> None:
    group = OTHERS[case.incident.symptom].group
    if case.tools.budget.left().calls > 0 and not case.missing("kafka_group_describe"):
        case.ask("kafka_group_describe", group=group)


def waiting(case: Casebook) -> tuple[int | None, tuple[str, ...]]:
    """How many messages wait on the other path for a consumer that is gone. None: nobody knows. Without any,
    the path has a consumer less and nothing to suffer from yet."""
    found = case.look("kafka_group_describe", group=OTHERS[case.incident.symptom].group)
    if found is None:
        return None, ()
    lag = 0 if found.data.members else sum(p.lag for p in found.data.partitions)
    return lag, found.evidence_ids
