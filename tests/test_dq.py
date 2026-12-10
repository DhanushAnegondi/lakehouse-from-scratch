import re
from collections.abc import Callable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from jobs.dq import main
from jobs.ingest_wikimedia import SCHEMA
from lakelog.actions import Clock, Txn, wall_ms
from lakelog.store import LocalStore
from lakelog.table import Table
from tests.conftest import FIXTURE_PATH
from tests.pipeline import APP, LINES, chunk, cursor, local_table

CHECKS = [f"C{i}" for i in range(1, 7)]


def ingested(
    tmp_path: Path,
    *,
    clock: Clock = wall_ms,
    versions: tuple[int, ...] = (1, 2, 3, 4, 5, 6),
    extra_n: int = 0,
) -> Path:
    uri = tmp_path / "wikimedia"
    table = Table.create(LocalStore(tmp_path), uri.name, SCHEMA, clock=clock)
    for k, version in enumerate(versions):
        last = LINES[50 * k + 49]
        n = 50 + (extra_n if k == len(versions) - 1 else 0)
        table.append(chunk(k, SCHEMA), Txn(APP, version, cursor(last, n)))
    return uri


FIXTURE = f"fixture:{FIXTURE_PATH}"


def dq(
    uri: Path, capsys: pytest.CaptureFixture[str], *extra: str, source: str = FIXTURE
) -> tuple[int, dict[str, str]]:
    code = main(["--table", str(uri), "--app-id", APP, "--source", source, "--max-lag-s", "0", *extra])
    rows: dict[str, str] = {}
    for line in capsys.readouterr().out.splitlines():
        if found := re.search(r"\b(C[1-6])\b", line):
            rows.setdefault(found.group(1), line.lower())
    return code, rows


def test_dq_passes_on_a_healthy_fixture_table(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code, rows = dq(ingested(tmp_path), capsys)
    assert code == 0
    assert sorted(rows) == CHECKS
    assert not [c for c, line in rows.items() if "fail" in line]
    assert len(re.findall(r"\b300\b", rows["C1"])) >= 3


def test_dq_passes_after_a_compaction(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    uri = ingested(tmp_path)
    assert local_table(uri).compact() == 7
    code, rows = dq(uri, capsys)
    assert code == 0
    assert "fail" not in rows["C5"]


def duplicate_meta_id(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    local_table(uri).append(pa.Table.from_pylist([LINES[7]], schema=SCHEMA))
    return uri


def fixture_id_deleted(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    local_table(uri).delete_where([("meta.id", "==", LINES[3]["meta"]["id"])])
    return uri


def live_file_missing(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    (uri / sorted(local_table(uri).snapshot().files)[0]).unlink()
    return uri


def live_file_rewritten_short(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    path = uri / sorted(local_table(uri).snapshot().files)[0]
    pq.write_table(pq.read_table(path).slice(0, 20), path)
    return uri


def rows_without_a_txn(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    fresh = LINES[0] | {"meta": LINES[0]["meta"] | {"id": "not-from-any-batch"}}
    local_table(uri).append(pa.Table.from_pylist([fresh], schema=SCHEMA))
    return uri


def compaction_lost_rows(tmp_path: Path) -> Path:
    uri = ingested(tmp_path)
    read = Table._read
    with pytest.MonkeyPatch.context() as m:
        m.setattr(Table, "_read", lambda self, *args: read(self, *args).slice(1))
        assert local_table(uri).compact() == 7
    return uri


PLANTED: dict[str, tuple[Callable[[Path], Path], str, str]] = {
    "duplicate-meta-id": (duplicate_meta_id, "C2", "live"),
    "fixture-id-deleted": (fixture_id_deleted, "C2", FIXTURE),
    "txn-version-gap": (lambda p: ingested(p, versions=(1, 2, 3, 5, 6, 7)), "C3", "live"),
    "batch-claims-one-row-more": (lambda p: ingested(p, extra_n=1), "C4", "live"),
    "rows-without-a-txn": (rows_without_a_txn, "C4", "live"),
    "live-file-missing": (live_file_missing, "C1", "live"),
    "live-file-rewritten-short": (live_file_rewritten_short, "C1", "live"),
    "compaction-lost-rows": (compaction_lost_rows, "C5", "live"),
}


@pytest.mark.parametrize(("plant", "check", "source"), PLANTED.values(), ids=PLANTED.keys())
def test_dq_fails_on_planted_defects(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    plant: Callable[[Path], Path],
    check: str,
    source: str,
) -> None:
    code, rows = dq(plant(tmp_path), capsys, source=source)
    assert code == 1
    assert "fail" in rows[check]


def test_dq_c1_fails_when_the_lakelog_reader_and_duckdb_disagree(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    uri = ingested(tmp_path)
    scan = Table.scan
    monkeypatch.setattr(Table, "scan", lambda self, *a, **k: scan(self, *a, **k).slice(1))
    code, rows = dq(uri, capsys, source="live")
    assert code == 1
    assert "fail" in rows["C1"]


def test_dq_flags_a_stale_table(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    uri = ingested(tmp_path, clock=lambda: wall_ms() - 61_000)
    code, rows = dq(uri, capsys, "--max-lag-s", "60")
    assert code == 1
    assert "fail" in rows["C6"]
    assert dq(uri, capsys, "--max-lag-s", "900")[0] == 0


def test_dq_exits_two_without_a_table(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert dq(tmp_path / "wikimedia", capsys)[0] == 2


@pytest.mark.parametrize("spec", ["fixtur", "live:x", "fixtures:x"])
def test_dq_exits_two_on_an_unknown_source(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], spec: str
) -> None:
    assert dq(ingested(tmp_path), capsys, source=spec)[0] == 2


def test_dq_skips_blank_fixture_lines(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    spaced = tmp_path / "spaced.jsonl"
    spaced.write_text("\n" + FIXTURE_PATH.read_text().replace("\n", "\n\n", 3) + "\n  \n")
    assert dq(ingested(tmp_path), capsys, source=f"fixture:{spaced}")[0] == 0


def test_dq_reports_a_commit_missing_below_a_checkpoint_as_failed_checks(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    uri = ingested(tmp_path)
    assert local_table(uri).checkpoint() == 6
    (uri / "_log" / f"{2:020d}.json").unlink()
    code, rows = dq(uri, capsys, source="live")
    assert code == 1
    assert sorted(rows) == CHECKS
    assert "fail" in rows["C3"]
    assert "fail" in rows["C4"]


BAD_COUNTS = {
    "no-cursor": None,
    "empty-object": "{}",
    "no-drop": '{"id":"x","n":0,"dup":0}',
    "n-false": '{"id":"x","n":false,"dup":0,"drop":0}',
    "negative": '{"id":"x","n":-1,"dup":-1,"drop":0}',
    "a-list": "[]",
}


@pytest.mark.parametrize("found", BAD_COUNTS.values(), ids=BAD_COUNTS.keys())
def test_dq_c4_fails_a_batch_without_valid_counts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], found: str | None
) -> None:
    uri = tmp_path / "wikimedia"
    Table.create(LocalStore(tmp_path), uri.name, SCHEMA).append(SCHEMA.empty_table(), Txn(APP, 1, found))
    code, rows = dq(uri, capsys, source="live")
    assert code == 1
    assert "fail" in rows["C4"]
