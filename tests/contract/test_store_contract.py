import os
import stat
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import boto3
import pyarrow as pa
import pytest
from botocore.config import Config

from lakelog.errors import NotFound, VersionExists
from lakelog.store import LocalStore, MemoryStore, ObjectInfo, ObjectStore, S3Store
from lakelog.table import Table
from tests.builders import Clock

WRITERS = 16
YEAR_2100_MS = int(datetime(2100, 1, 1, tzinfo=UTC).timestamp() * 1000)


def minio_store() -> S3Store:
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
        config=Config(max_pool_connections=WRITERS),
    )
    bucket = f"contract-{uuid.uuid4().hex[:12]}"
    client.create_bucket(Bucket=bucket)
    return S3Store(client, bucket, "lakelog")


@pytest.fixture(
    params=[
        "memory",
        "local",
        pytest.param("s3", marks=pytest.mark.integration),
    ]
)
def store(request: pytest.FixtureRequest, tmp_path: Path) -> ObjectStore:
    if request.param == "memory":
        return MemoryStore()
    if request.param == "local":
        return LocalStore(tmp_path)
    return minio_store()


def test_get_of_a_missing_key_raises_not_found(store: ObjectStore) -> None:
    with pytest.raises(NotFound):
        store.get("t/missing.json")


def test_put_then_get_returns_the_bytes_and_a_second_put_overwrites(store: ObjectStore) -> None:
    store.put("t/data/a.parquet", b"one")
    assert store.get("t/data/a.parquet") == b"one"
    store.put("t/data/a.parquet", b"two")
    assert store.get("t/data/a.parquet") == b"two"


@pytest.mark.parametrize("second", [b"first", b"second"], ids=["identical-bytes", "different-bytes"])
def test_second_put_if_absent_raises_version_exists_and_keeps_the_first_bytes(
    store: ObjectStore, second: bytes
) -> None:
    store.put_if_absent("t/_log/00000000000000000000.json", b"first")
    with pytest.raises(VersionExists):
        store.put_if_absent("t/_log/00000000000000000000.json", second)
    assert store.get("t/_log/00000000000000000000.json") == b"first"


def test_put_if_absent_refuses_a_key_written_by_put(store: ObjectStore) -> None:
    store.put("t/k", b"put")
    with pytest.raises(VersionExists):
        store.put_if_absent("t/k", b"claim")
    assert store.get("t/k") == b"put"


def test_delete_removes_a_key_and_a_missing_key_is_not_an_error(store: ObjectStore) -> None:
    store.put("t/k", b"x")
    store.delete("t/k")
    store.delete("t/k")
    store.delete("t/never")
    with pytest.raises(NotFound):
        store.get("t/k")


def test_list_returns_object_info_for_every_key_under_the_prefix_sorted_by_key(store: ObjectStore) -> None:
    for key in ["t/c", "t/b/1", "t/b-x", "t/b/0", "u/a"]:
        store.put(key, b"x")
    listed = store.list("t/")
    assert all(isinstance(o, ObjectInfo) for o in listed)
    assert [o.key for o in listed] == ["t/b-x", "t/b/0", "t/b/1", "t/c"]
    assert [o.key for o in store.list("t/b/")] == ["t/b/0", "t/b/1"]
    assert [o.key for o in store.list("t/b")] == ["t/b-x", "t/b/0", "t/b/1"]


def test_list_of_a_missing_prefix_is_empty(store: ObjectStore) -> None:
    store.put("t/a", b"x")
    assert store.list("nothing/here/") == []


def test_list_omits_deleted_keys(store: ObjectStore) -> None:
    store.put("t/a", b"x")
    store.put("t/b", b"x")
    store.delete("t/a")
    assert [o.key for o in store.list("t/")] == ["t/b"]


@pytest.mark.parametrize("key", ["/t/a", "t/../a", "../a", "t/./../../a", ".lakelog-tmp/a", "t/a\x00b"])
def test_a_key_that_is_absolute_or_climbs_raises_value_error(store: ObjectStore, key: str) -> None:
    with pytest.raises(ValueError):
        store.put(key, b"x")
    with pytest.raises(ValueError):
        store.put_if_absent(key, b"x")
    with pytest.raises(ValueError):
        store.get(key)
    with pytest.raises(ValueError):
        store.delete(key)
    with pytest.raises(ValueError):
        store.list(key)


@pytest.mark.parametrize("prefix", ["/", "/t", "/t/", "..", "../", "t/..", "t/../", ".", "t//", "t/./a"])
def test_a_list_prefix_that_is_absolute_or_climbs_raises_value_error(store: ObjectStore, prefix: str) -> None:
    with pytest.raises(ValueError):
        store.list(prefix)


def test_get_of_a_key_that_is_only_a_directory_raises_not_found_and_delete_leaves_it(
    store: ObjectStore,
) -> None:
    store.put("t/a/b", b"x")
    with pytest.raises(NotFound):
        store.get("t/a")
    with pytest.raises(NotFound):
        store.get("t/a/b/c")
    store.delete("t/a")
    assert store.get("t/a/b") == b"x"


def test_sixteen_racing_put_if_absent_calls_have_exactly_one_winner(store: ObjectStore) -> None:
    start = threading.Barrier(WRITERS)

    def attempt(writer: int) -> bool:
        start.wait()
        try:
            store.put_if_absent("t/_log/00000000000000000001.json", f"writer-{writer}".encode())
        except VersionExists:
            return False
        return True

    with ThreadPoolExecutor(WRITERS) as pool:
        won = list(pool.map(attempt, range(WRITERS)))

    assert won.count(True) == 1
    assert store.get("t/_log/00000000000000000001.json") == f"writer-{won.index(True)}".encode()


def test_mtime_comes_from_storage_not_from_a_writer_clock(store: ObjectStore) -> None:
    table = Table.create(store, "t", pa.schema([("x", pa.int64())]), clock=Clock(YEAR_2100_MS))
    table.append(pa.table({"x": pa.array([1, 2], pa.int64())}))
    wall_ms = time.time_ns() // 10**6
    listed = store.list("t/")
    assert len(listed) == 3
    assert all(abs(o.mtime_ms - wall_ms) < 60_000 for o in listed)


def test_local_list_hides_temp_files(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    (tmp_path / ".lakelog-tmp").mkdir()
    (tmp_path / ".lakelog-tmp" / "abc").write_bytes(b"partial")
    store.put("t/a", b"x")
    assert [o.key for o in store.list("")] == ["t/a"]


def test_local_temp_dir_is_empty_after_a_lost_race(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    store.put_if_absent("t/_log/00000000000000000000.json", b"first")
    with pytest.raises(VersionExists):
        store.put_if_absent("t/_log/00000000000000000000.json", b"second")
    tmp = tmp_path / ".lakelog-tmp"
    assert not tmp.exists() or list(tmp.iterdir()) == []


@pytest.mark.parametrize("write", ["put", "put_if_absent"])
def test_local_write_fsyncs_the_temp_file_with_every_byte_in_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, write: str
) -> None:
    data = b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":7}}\n'
    synced_file_sizes: list[int] = []
    fsync = os.fsync

    def recording_fsync(fd: int) -> None:
        info = os.fstat(fd)
        if stat.S_ISREG(info.st_mode):
            synced_file_sizes.append(info.st_size)
        fsync(fd)

    monkeypatch.setattr(os, "fsync", recording_fsync)
    getattr(LocalStore(tmp_path), write)("t/_log/00000000000000000000.json", data)
    assert synced_file_sizes == [len(data)]


def test_local_put_if_absent_fsyncs_every_directory_it_creates_and_their_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: dict[int, str] = {}
    synced_dirs: list[str] = []
    os_open, fsync = os.open, os.fsync

    def recording_open(path: str | Path, flags: int, *args: int, **kwargs: int) -> int:
        fd = os_open(path, flags, *args, **kwargs)
        opened[fd] = Path(path).relative_to(tmp_path).as_posix()
        return fd

    def recording_fsync(fd: int) -> None:
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            synced_dirs.append(opened[fd])
        fsync(fd)

    monkeypatch.setattr(os, "open", recording_open)
    monkeypatch.setattr(os, "fsync", recording_fsync)
    store = LocalStore(tmp_path)
    store.put_if_absent("t/_log/00000000000000000000.json", b"v0")
    assert {"t/_log", "t", "."} <= set(synced_dirs)
    synced_dirs.clear()
    store.put_if_absent("t/_log/00000000000000000001.json", b"v1")
    assert "t/_log" in synced_dirs


def test_local_store_on_a_missing_root_fsyncs_the_parent_of_every_directory_it_creates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: dict[int, str] = {}
    synced_dirs: list[str] = []
    os_open, fsync = os.open, os.fsync

    def recording_open(path: str | Path, flags: int, *args: int, **kwargs: int) -> int:
        fd = os_open(path, flags, *args, **kwargs)
        opened[fd] = os.path.relpath(path, tmp_path)
        return fd

    def recording_fsync(fd: int) -> None:
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            synced_dirs.append(opened[fd])
        fsync(fd)

    monkeypatch.setattr(os, "open", recording_open)
    monkeypatch.setattr(os, "fsync", recording_fsync)
    store = LocalStore(tmp_path / "base" / "newroot")
    store.put_if_absent("t/_log/00000000000000000000.json", b"v0")
    assert {"base/newroot/t/_log", "base/newroot/t", "base/newroot", "base", "."} <= set(synced_dirs)
    assert store.get("t/_log/00000000000000000000.json") == b"v0"


def test_local_list_skips_a_file_deleted_while_listing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = LocalStore(tmp_path)
    store.put("t/a", b"x")
    store.put("t/b", b"x")
    rglob = Path.rglob

    def rglob_then_delete_a(self: Path, pattern: str) -> Iterator[Path]:
        yield from rglob(self, pattern)
        (tmp_path / "t" / "a").unlink()

    monkeypatch.setattr(Path, "rglob", rglob_then_delete_a)
    assert [o.key for o in store.list("t/")] == ["t/b"]
