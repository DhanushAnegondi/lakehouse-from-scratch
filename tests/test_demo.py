from pathlib import Path

import pytest

from demo.table_demo import main


def test_demo_runs_clean_on_local_store(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--root", str(tmp_path / "store")]) == 0
    out = capsys.readouterr().out
    assert [line[:2] for line in out.splitlines()[1:]] == [f"{n}." for n in range(1, 9)]
