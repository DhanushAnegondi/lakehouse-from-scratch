from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import overload

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from lakelog.actions import (
    Action,
    Add,
    Clock,
    Commit,
    CommitInfo,
    Metadata,
    Protocol,
    Remove,
    Txn,
    Version,
    schema_from_arrow,
    schema_to_arrow,
    walk,
    wall_ms,
)
from lakelog.checkpoint import INTERVAL
from lakelog.commit import RetryPolicy, Transaction, check_writable, commit, committed_txn
from lakelog.conflict import Isolation
from lakelog.errors import CorruptTable, NotFound, SchemaMismatch
from lakelog.log import (
    CUT,
    catch_up,
    commit_key,
    data_key,
    latest_listed,
    load_snapshot,
    new_data_path,
    read_commit,
    read_commits,
    version_at,
    warn,
    write_checkpoint,
)
from lakelog.replay import Snapshot, replay
from lakelog.store import ObjectStore


class Table:
    def __init__(
        self, store: ObjectStore, path: str, clock: Clock, retry: RetryPolicy = RetryPolicy()
    ) -> None:
        self.store = store
        self.path = path
        self.clock = clock
        self.retry = retry
        self._latest: Snapshot | None = None

    @classmethod
    def create(
        cls,
        store: ObjectStore,
        path: str,
        schema: pa.Schema,
        *,
        clock: Clock = wall_ms,
        retry: RetryPolicy = RetryPolicy(),
    ) -> Table:
        fields = schema_from_arrow(schema)
        metadata = Metadata(uuid.uuid4().hex, fields, max((f.id for f in walk(fields)), default=0) + 1)
        commit(store, path, Transaction(None, (Protocol(1, 1), metadata), "create"), clock, retry)
        return cls(store, path, clock, retry)

    @classmethod
    def open(
        cls, store: ObjectStore, path: str, *, clock: Clock = wall_ms, retry: RetryPolicy = RetryPolicy()
    ) -> Table:
        try:
            store.get(commit_key(path, 0))
        except NotFound:
            raise NotFound(f"no table at {path}") from None
        return cls(store, path, clock, retry)

    @overload
    def append(self, data: pa.Table) -> Version: ...
    @overload
    def append(self, data: pa.Table, txn: Txn) -> Version | None: ...
    def append(self, data: pa.Table, txn: Txn | None = None) -> Version | None:
        read = self.snapshot()
        check_writable(read)
        schema = schema_to_arrow(read.metadata.schema)
        if data.schema != schema:
            raise SchemaMismatch(f"append schema differs from the table schema:\n{data.schema}\n!=\n{schema}")
        if txn is not None and committed_txn(read, (txn,)):
            return self._commit(Transaction(read, (txn,), "append"))
        actions: tuple[Action, ...] = (self._write(data, schema),) if data.num_rows else ()
        version = self._commit(Transaction(read, actions + ((txn,) if txn else ()), "append"))
        assert txn is not None or version is not None
        return version

    def delete_where(
        self, filter: pc.Expression, *, isolation: Isolation = "write_serializable"
    ) -> Version | None:
        read = self.snapshot()
        check_writable(read)
        schema = schema_to_arrow(read.metadata.schema)
        actions: list[Action] = []
        for path in sorted(read.files):
            rows = self._read(path)
            hit, keep = rows.filter(filter), rows.filter(~filter | filter.is_null())
            assert hit.num_rows + keep.num_rows == rows.num_rows, f"{path}: filter split lost rows"
            if hit.num_rows:
                actions += [Remove(path), self._write(keep, schema)] if keep.num_rows else [Remove(path)]
        if not actions:
            return None
        return self._commit(
            Transaction(read, tuple(actions), "delete", frozenset(read.files), lambda _: True, isolation)
        )

    def scan(self, version: Version | None = None, *, as_of: int | None = None) -> pa.Table:
        snap = self.snapshot(version, as_of=as_of)
        parts = [self._read(p) for p in sorted(snap.files)]
        return pa.concat_tables([schema_to_arrow(snap.metadata.schema).empty_table(), *parts])

    def snapshot(self, version: Version | None = None, *, as_of: int | None = None) -> Snapshot:
        if version is not None and as_of is not None:
            raise ValueError("pass a version or as_of, not both")
        if as_of is not None:
            version = version_at(self.store, self.path, as_of, self.snapshot())
        if version is not None:
            if self._latest is not None and self._latest.version == version:
                return self._latest
            return load_snapshot(self.store, self.path, version)
        latest = None
        if self._latest is not None:
            latest, winners = catch_up(self.store, self.path, self._latest)
            latest = None if len(winners) == CUT else latest
        self._latest = latest or load_snapshot(self.store, self.path)
        return self._latest

    def checkpoint(self) -> Version:
        snap = self.snapshot()
        check_writable(snap)
        try:
            commit_id = read_commit(self.store, self.path, snap.version).info.commit_id
        except NotFound:  # this handle cached a longer history than the table now holds
            self._latest = None
            raise CorruptTable(f"{self.path} has no commit {snap.version}; this handle is stale") from None
        self._persist(snap, commit_id)
        return snap.version

    def history(self) -> list[tuple[Version, CommitInfo]]:
        seen: list[tuple[Version, CommitInfo]] = []
        top = latest_listed(self.store, self.path)

        def recorded() -> Iterator[tuple[Version, Commit]]:
            for version, c in read_commits(self.store, self.path, top):
                seen.append((version, c.info))
                yield version, c

        replay(recorded())
        return seen[::-1]

    def _commit(self, txn: Transaction) -> Version | None:
        version = commit(self.store, self.path, txn, self.clock, self.retry)
        if version is not None and version % INTERVAL == 0:
            try:
                self._checkpoint_at(txn, version)
            except Exception as e:  # a durable commit must never turn into a raised error
                warn(self.path, version, "failed", repr(e))
        return version

    def _checkpoint_at(self, txn: Transaction, version: Version) -> None:
        assert txn.read is not None
        base = txn.read
        if version - base.version > INTERVAL:
            base = load_snapshot(self.store, self.path, Version(version - 1))
        snap, winners = catch_up(self.store, self.path, base, limit=version - base.version)
        if snap.version != version:  # a GET missed a written commit; never point back at an older one
            raise NotFound(f"caught up to {snap.version}, not {version}")
        self._persist(snap, winners[-1][1].info.commit_id)

    def _persist(self, snap: Snapshot, commit_id: str) -> None:
        table_id = load_snapshot(self.store, self.path, Version(0)).metadata.table_id
        if table_id != snap.metadata.table_id:  # this handle cached the table before it was recreated
            self._latest = None
            raise CorruptTable(
                f"{self.path} is table {table_id}, but this handle's snapshot is of {snap.metadata.table_id}"
            )
        write_checkpoint(self.store, self.path, snap, commit_id)

    def _read(self, path: str) -> pa.Table:
        return pq.read_table(pa.BufferReader(self.store.get(data_key(self.path, path))))

    def _write(self, data: pa.Table, schema: pa.Schema) -> Add:
        sink = pa.BufferOutputStream()
        pq.write_table(data.cast(schema), sink)
        parquet = sink.getvalue().to_pybytes()
        path = new_data_path()
        self.store.put(data_key(self.path, path), parquet)
        return Add(path, len(parquet))
