import pytest

from lakelog.actions import Add, Protocol, Version
from lakelog.errors import CorruptTable, NotFound, UnsupportedProtocol
from lakelog.log import load_snapshot
from lakelog.store import MemoryStore
from tests.builders import commit, genesis, put_commit

INFO_V1 = b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":2000}}\n'
NEWER_V1 = (
    INFO_V1 + b'{"protocol":{"min_reader_version":2,"min_writer_version":2}}\n'
    b'{"metadata":{"next_field_id":2,"schema":{"fields":[{"id":1,"name":"d","nullable":true,'
    b'"type":"date32"}]},"table_id":"t"}}\n'
    b'{"domain_metadata":{"domain":"x"}}\n'
)


def test_load_snapshot_reads_the_latest_version_and_any_earlier_one() -> None:
    store = MemoryStore()
    a = Add("data/a", 1)
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, commit(1001, a))
    assert load_snapshot(store, "t").version == 1
    assert dict(load_snapshot(store, "t").files) == {"data/a": a}
    assert dict(load_snapshot(store, "t", Version(0)).files) == {}


def test_load_snapshot_ignores_foreign_keys_in_the_log_directory() -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    store.put("t/_log/_last_checkpoint", b"{}")
    store.put("t/_log/00000000000000000001.json.tmp", b"garbage")
    store.put("t/_log/x.json.tmp", b"garbage")
    store.put("t/_log/1.json", b"garbage")
    store.put(f"t/_log/{'\u0661' * 20}.json", b"garbage")
    assert load_snapshot(store, "t").version == 0


def test_load_snapshot_of_an_empty_log_raises_not_found() -> None:
    with pytest.raises(NotFound):
        load_snapshot(MemoryStore(), "t")


@pytest.mark.parametrize("version", [2, -1], ids=["past-the-latest", "negative"])
def test_load_snapshot_of_a_version_outside_the_log_raises_not_found(version: int) -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, commit(1001))
    with pytest.raises(NotFound):
        load_snapshot(store, "t", Version(version))


def test_a_gap_in_the_log_is_corrupt_but_versions_below_it_still_load() -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, commit(1001))
    put_commit(store, "t", 3, commit(1003))
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")
    assert load_snapshot(store, "t", Version(1)).version == 1
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t", Version(2))


def test_a_log_that_starts_at_version_one_is_corrupt() -> None:
    store = MemoryStore()
    put_commit(store, "t", 1, genesis(1000))
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")


def test_reader_version_bump_raises_unsupported_protocol_and_older_versions_still_load() -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, NEWER_V1)
    put_commit(store, "t", 2, b"not even json\n")
    with pytest.raises(UnsupportedProtocol):
        load_snapshot(store, "t")
    assert load_snapshot(store, "t", Version(0)).protocol == Protocol(1, 1)


def test_unknown_action_tag_under_reader_version_one_is_corrupt() -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, INFO_V1 + b'{"domain_metadata":{"domain":"x"}}\n')
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")


def test_a_commit_file_that_is_not_json_is_corrupt() -> None:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    put_commit(store, "t", 1, b"{truncated")
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")
