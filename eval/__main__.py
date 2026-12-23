"""``python -m eval``: which samples of the prototype set exist, and whether the oracle judges them well."""

import logging
import sys

from eval.reference import problems
from eval.samples import load


def main() -> int:
    logging.getLogger("rootcause.audit").setLevel(logging.ERROR)  # hidden sources fail on purpose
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
