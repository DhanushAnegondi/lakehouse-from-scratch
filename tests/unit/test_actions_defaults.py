import pytest

from lakelog.actions import Add, Commit, CommitInfo, Remove, Version, decode_commit, encode_commit
from lakelog.errors import CorruptTable
from lakelog.log import write_commit
from lakelog.store import MemoryStore

M1_BYTES = (
    b'{"commit_info":{"commit_id":"c","operation":"append","timestamp_ms":1}}\n'
    b'{"add":{"path":"data/a","size":1}}\n'
    b'{"remove":{"path":"data/b"}}\n'
)


def test_fields_at_their_defaults_are_left_out_so_m1_commits_encode_to_the_same_bytes() -> None:
    staged = Commit(CommitInfo(1, "append", "c"), (Add("data/a", 1), Remove("data/b")))
    assert encode_commit(staged) == M1_BYTES


def test_m1_bytes_decode_with_data_change_true_and_no_read_version() -> None:
    decoded = decode_commit(M1_BYTES)
    assert decoded.info.read_version is None
    assert [a.data_change for a in decoded.actions if isinstance(a, Add | Remove)] == [True, True]


def test_non_default_fields_are_written_and_read_back() -> None:
    staged = Commit(
        CommitInfo(1, "compact", "c", read_version=7),
        (Add("data/a", 1, data_change=False), Remove("data/b", data_change=False)),
    )
    wire = encode_commit(staged)
    assert wire == (
        b'{"commit_info":{"commit_id":"c","operation":"compact","read_version":7,"timestamp_ms":1}}\n'
        b'{"add":{"data_change":false,"path":"data/a","size":1}}\n'
        b'{"remove":{"data_change":false,"path":"data/b"}}\n'
    )
    assert decode_commit(wire) == staged


def test_defaults_are_true_and_none() -> None:
    assert Add("data/a", 1).data_change is True
    assert Remove("data/a").data_change is True
    assert CommitInfo(1, "append", "c").read_version is None


@pytest.mark.parametrize(
    "line",
    [
        b'{"add":{"data_change":"no","path":"data/a","size":1}}\n',
        b'{"add":{"data_change":0,"path":"data/a","size":1}}\n',
        b'{"remove":{"data_change":null,"path":"data/a"}}\n',
    ],
    ids=["string", "int", "null"],
)
def test_a_data_change_that_is_not_a_bool_is_corrupt(line: bytes) -> None:
    with pytest.raises(CorruptTable):
        decode_commit(b'{"commit_info":{"commit_id":"c","operation":"append","timestamp_ms":1}}\n' + line)


@pytest.mark.parametrize("value", [0, 1], ids=["int-0", "int-1"])
def test_a_data_change_that_is_not_a_bool_is_refused_before_it_is_written(value: int) -> None:
    store = MemoryStore()
    staged = Commit(CommitInfo(1, "append", "c"), (Add("data/a", 1, data_change=value),))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="no reader can decode"):
        write_commit(store, "t", Version(0), staged)
    assert store.list("t/") == []
