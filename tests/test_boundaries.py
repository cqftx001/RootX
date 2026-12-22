"""The import contract has to fail when someone breaks it, not only pass today."""

import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _lint(project: Path) -> subprocess.CompletedProcess[str]:
    script = Path(sys.executable).with_name("lint-imports")
    return subprocess.run([script, "--no-cache"], cwd=project, capture_output=True, text=True, check=False)


def test_agent_cannot_import_the_lab_or_the_evaluator(tmp_path: Path) -> None:
    for name in ("rootcause", "lab", "eval"):
        shutil.copytree(ROOT / name, tmp_path / name, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy(ROOT / "pyproject.toml", tmp_path)
    assert _lint(tmp_path).returncode == 0

    for forbidden in ("lab", "eval"):
        leak = tmp_path / "rootcause" / "leak.py"
        leak.write_text(f"import {forbidden}\n", encoding="utf-8")
        result = _lint(tmp_path)
        assert result.returncode == 1, result.stdout + result.stderr
        assert f"rootcause.leak -> {forbidden}" in result.stdout
