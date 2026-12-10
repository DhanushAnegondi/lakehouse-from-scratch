import logging
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from lakelog.actions import Version
from lakelog.log import load_snapshot
from lakelog.replay import replay
from lakelog.table import Table
from tests.builders import log_key
from tests.chaos.harness import minio_store
from tests.checkpoints import (
    Requests,
    checkpointed,
    ckpt_key,
    grown,
    pointer,
    pointer_key,
    replayed,
    warnings,
    write_ten_k,
)

pytestmark = [pytest.mark.integration, pytest.mark.timeout(300)]


def test_checkpoints_are_written_and_read_back_on_minio(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.checkpoint")
    store = minio_store()
    grown(store, 25)
    assert checkpointed(store) == [10, 20]
    assert pointer(store) == {"version": 20}
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 0
    assert sorted(counted.gets()) == sorted(
        [pointer_key("t"), ckpt_key("t", 20), *(log_key("t", v) for v in range(20, 27))]
    )
    store.put(ckpt_key("t", 20), store.get(ckpt_key("t", 20))[:200])
    assert load_snapshot(store, "t") == replayed(store, "t", 25)
    assert load_snapshot(store, "t", Version(23)) == replayed(store, "t", 23)
    assert warnings(caplog)


def test_a_cold_load_at_ten_thousand_commits_on_minio_is_under_two_seconds(tmp_path: Path) -> None:
    log = write_ten_k(tmp_path)
    store = minio_store()
    files = [p for p in tmp_path.rglob("*") if p.is_file() and ".lakelog-tmp" not in p.parts]
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda p: store.put(p.relative_to(tmp_path).as_posix(), p.read_bytes()), files))
    counted = Requests(store)
    started = time.perf_counter()
    snap = Table.open(counted, "t").snapshot()
    elapsed = time.perf_counter() - started
    assert snap == replay(log)
    assert elapsed < 2.0
    assert counted.lists() == 0
    assert len(counted.gets()) <= 14
