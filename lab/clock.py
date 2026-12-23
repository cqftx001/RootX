"""One clock for a whole run: epoch seconds that never jump when the system time is corrected."""

import time

_OFFSET = time.time() - time.monotonic()


def now() -> float:
    return _OFFSET + time.monotonic()
