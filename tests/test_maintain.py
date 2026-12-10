import json
import logging
import os
import time
from pathlib import Path

import pytest

from jobs.maintain import main
from lakelog.errors import Conflict
from lakelog.store import TMP, LocalStore
from lakelog.table import Table
from tests.builders import ordered
from tests.conftest import FIXTURE_SCHEMA
from tests.pipeline import LINES, chunk, data_keys, local_table


def two_hours_old(path: Path) -> Path:
    old = time.time() - 2 * 3600
    os.utime(path, (old, old))
    return path


def built(tmp_path: Path) -> Path:
    uri = tmp_path / "wikimedia"
    table = Table.create(LocalStore(tmp_path), uri.name, FIXTURE_SCHEMA)
    for k in range(6):
        table.append(chunk(k, FIXTURE_SCHEMA))
    orphan = uri / "data" / "orphan.parquet"
    orphan.write_bytes(b"a crashed writer's file")
    two_hours_old(orphan)
    temp = tmp_path / TMP
    temp.mkdir(exist_ok=True)
    (temp / "old").write_bytes(b"torn")
    two_hours_old(temp / "old")
    (temp / "fresh").write_bytes(b"in flight")
    return uri


def listing(root: Path) -> list[tuple[str, int]]:
    return sorted(
        (p.relative_to(root).as_posix(), p.stat().st_mtime_ns) for p in root.rglob("*") if p.is_file()
    )


def maintain(uri: Path, *extra: str) -> int:
    return main(["--table", str(uri), "--retention-hours", "1", *extra])


def pointed(uri: Path) -> int:
    return int(json.loads((uri / "_log" / "_last_checkpoint").read_bytes())["version"])


def test_a_dry_run_changes_nothing(tmp_path: Path) -> None:
    uri = built(tmp_path)
    before = listing(tmp_path)
    assert maintain(uri, "--dry-run") == 0
    assert listing(tmp_path) == before


def test_maintain_compacts_then_checkpoints_then_vacuums(tmp_path: Path) -> None:
    uri = built(tmp_path)
    assert maintain(uri) == 0
    table = local_table(uri)
    snap = table.snapshot()
    assert snap.version == 7
    assert len(snap.files) == 1
    assert pointed(uri) == 7
    assert "data/orphan.parquet" not in data_keys(table.store, uri.name)
    assert sorted(p.name for p in (tmp_path / TMP).iterdir()) == ["fresh"]
    assert ordered(table.scan().to_pylist()) == ordered(LINES)


@pytest.mark.parametrize(
    ("error", "code"), [(Conflict("ConcurrentDeleteDelete", 7, "data/x"), 0), (RuntimeError("boom"), 1)]
)
def test_maintain_runs_every_step_after_a_failed_compaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
    error: Exception,
    code: int,
) -> None:
    caplog.set_level(logging.DEBUG)
    uri = built(tmp_path)

    def compact(self: Table, *args: object, **kwargs: object) -> None:
        raise error

    monkeypatch.setattr(Table, "compact", compact)
    assert maintain(uri) == code
    assert pointed(uri) == 6
    assert "data/orphan.parquet" not in data_keys(local_table(uri).store, uri.name)
    assert sorted(p.name for p in (tmp_path / TMP).iterdir()) == ["fresh"]
    if isinstance(error, Conflict):
        logged = [
            r.getMessage() + json.dumps(r.__dict__.get("lakelog", {}), default=str) for r in caplog.records
        ]
        out, err = capfd.readouterr()
        assert any("conflict" in text.lower() for text in [*logged, out, err])
