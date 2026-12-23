from functools import partial
from pathlib import Path

import pytest
from scenes import Make, record, record_like


@pytest.fixture
def make(tmp_path: Path) -> Make:
    return partial(record, tmp_path)


@pytest.fixture
def make_like(tmp_path: Path) -> Make:
    return partial(record_like, tmp_path)
