import os
from collections.abc import Callable

import pytest

from lakelog.actions import Add, CommitInfo, Remove, Txn, decode_commit
from lakelog.errors import CorruptTable

LONE = os.fsdecode(b"\xff")
INT64_MAX = 2**63 - 1

UNSAFE: dict[str, Callable[[], object]] = {
    "add-path-surrogate": lambda: Add(f"data/{LONE}", 1),
    "add-stats-surrogate": lambda: Add("data/a", 1, LONE),
    "add-size-2**63": lambda: Add("data/a", 2**63),
    "remove-path-surrogate": lambda: Remove(f"data/{LONE}"),
    "txn-app-surrogate": lambda: Txn(LONE, 1),
    "txn-cursor-surrogate": lambda: Txn("ingest", 1, LONE),
    "txn-version-2**63": lambda: Txn("ingest", 2**63),
    "commit-info-timestamp-2**63": lambda: CommitInfo(2**63, "append", "c"),
    "commit-info-timestamp-below-int64": lambda: CommitInfo(-(2**63) - 1, "append", "c"),
}


@pytest.mark.parametrize("build", UNSAFE.values(), ids=UNSAFE.keys())
def test_an_action_a_checkpoint_cannot_hold_is_refused_at_its_constructor(
    build: Callable[[], object],
) -> None:
    with pytest.raises(ValueError):
        build()


def test_the_int64_and_unicode_edges_a_checkpoint_can_hold_are_accepted() -> None:
    assert Add("data/é\U0001f600", INT64_MAX, "é").size == INT64_MAX
    assert Txn("é", INT64_MAX, "").cursor == ""
    assert CommitInfo(INT64_MAX, "append", "c").timestamp_ms == INT64_MAX
    assert CommitInfo(-INT64_MAX - 1, "append", "c").timestamp_ms == -INT64_MAX - 1


@pytest.mark.parametrize(
    "line",
    [b'{"add":{"path":"data/a","size":9223372036854775808}}', b'{"txn":{"app_id":"\\udcff","version":1}}'],
    ids=["size-2**63", "escaped-lone-surrogate"],
)
def test_a_hand_written_commit_holding_an_unsafe_value_is_corrupt(line: bytes) -> None:
    info = b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":2000}}\n'
    with pytest.raises(CorruptTable):
        decode_commit(info + line + b"\n")
