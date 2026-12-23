"""MySQL statement statistics only ever grow, so a time window is the difference of two readings."""

from rootcause.tools.models import DigestList, DigestStat


def between(before: DigestList, after: DigestList) -> dict[str, DigestStat | None]:
    """What ran between two readings, by digest.

    None means unknown: the counters were reset in between (``first_seen`` moved), or the statement was not
    among those read before (it may be new, or it may only have ranked lower). ``max_ms`` is not a window
    value: it stays the maximum since ``first_seen``.
    """
    earlier = {row.digest_id: row for row in before.digests}
    result: dict[str, DigestStat | None] = {}
    for row in after.digests:
        old = earlier.get(row.digest_id)
        counters = ("executions", "total_ms", "rows_examined", "rows_sent")
        if old is None or old.first_seen != row.first_seen:
            result[row.digest_id] = None
        else:
            result[row.digest_id] = row.model_copy(
                update={name: getattr(row, name) - getattr(old, name) for name in counters}
            )
    return result
