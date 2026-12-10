import time
from pathlib import Path

import pytest

from lakelog.actions import Commit, Version
from lakelog.replay import Snapshot, replay
from lakelog.store import LocalStore
from lakelog.table import Table
from tests.checkpoints import Requests, write_ten_k

pytestmark = pytest.mark.timeout(120)

TS_7777 = 1000 + 2 * 7777


@pytest.fixture(scope="session")
def ten_k(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, list[tuple[Version, Commit]]]:
    root = tmp_path_factory.mktemp("ten_k")
    return root, write_ten_k(root)


@pytest.fixture(scope="session")
def ten_k_latest(ten_k: tuple[Path, list[tuple[Version, Commit]]]) -> Snapshot:
    return replay(ten_k[1])


def test_a_cold_load_at_ten_thousand_commits_is_under_two_seconds_with_no_list_and_fourteen_gets(
    ten_k: tuple[Path, list[tuple[Version, Commit]]], ten_k_latest: Snapshot
) -> None:
    store = Requests(LocalStore(ten_k[0]))
    started = time.perf_counter()
    snap = Table.open(store, "t").snapshot()
    elapsed = time.perf_counter() - started
    assert snap == ten_k_latest
    assert elapsed < 2.0
    assert store.lists() == 0
    assert len(store.gets()) <= 14


@pytest.mark.parametrize(("as_of", "version"), [(TS_7777 - 1, 7776), (TS_7777, 7777), (TS_7777 + 1, 7777)])
def test_as_of_at_ten_thousand_commits_binary_searches_instead_of_reading_every_commit(
    ten_k: tuple[Path, list[tuple[Version, Commit]]], as_of: int, version: int
) -> None:
    store = Requests(LocalStore(ten_k[0]))
    table = Table.open(store, "t")
    table.snapshot()
    store.calls.clear()
    snap = table.snapshot(as_of=as_of)
    assert snap == replay(ten_k[1][: version + 1])
    assert store.lists() == 0
    assert len(store.gets()) <= 1 + 15 + 11


def test_a_cold_as_of_at_ten_thousand_commits_stays_near_forty_requests(
    ten_k: tuple[Path, list[tuple[Version, Commit]]],
) -> None:
    store = Requests(LocalStore(ten_k[0]))
    assert Table.open(store, "t").snapshot(as_of=TS_7777).version == 7777
    assert store.lists() == 0
    assert len(store.gets()) <= 40
