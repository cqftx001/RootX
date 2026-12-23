from functools import partial
from pathlib import Path

import pytest
from scenes import Make, record


@pytest.fixture
def make(tmp_path: Path) -> Make:
    return partial(record, tmp_path)
