"""``python -m eval``: which samples of the prototype set exist, and whether the oracle judges them well.
``python -m eval compare`` runs the strategies without a model on them, ``compare model`` all of them: that
sends the recorded evidence to Alibaba Cloud and costs money. ``onsets`` measures how well the timelines date
the injected faults, ``queries`` whether the query that lacks an index is found, and ``routes``
which samples the rules hand on, and why."""

import logging
import sys

from eval import compare, onsets, queries, routes
from eval.reference import problems
from eval.samples import load
from rootcause.diagnosis.qwen import Qwen


def main() -> int:
    logging.getLogger("rootcause.audit").setLevel(logging.ERROR)  # hidden sources fail on purpose
    if sys.argv[1:] == ["compare"]:
        return compare.main()
    if sys.argv[1:] == ["compare", "model"]:
        return compare.main(Qwen.from_environment())
    if sys.argv[1:] == ["onsets"]:
        return onsets.main()
    if sys.argv[1:] == ["queries"]:
        return queries.main()
    if sys.argv[1:] == ["routes"]:
        return routes.main()
    if sys.argv[1:]:
        print(__doc__)
        return 2
    bad = 0
    for name, sample in load().items():
        if isinstance(sample, str):
            print(f"{name}: no sample, {sample}")
            bad += 1
            continue
        found = list(problems(sample))
        print(f"{name}: {sample.truth.verdict}, {'; '.join(found) or 'oracle ok'}")
        bad += bool(found)
    return bool(bad)


if __name__ == "__main__":
    sys.exit(main())
