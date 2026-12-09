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
from lakelog.commit import RetryPolicy, Transaction, check_writable, commit, committed_txn
from lakelog.conflict import Isolation
from lakelog.errors import NotFound, SchemaMismatch
from lakelog.log import (
    catch_up,
    data_key,
    latest_listed,
    list_versions,
    load_snapshot,
    new_data_path,
    read_commits,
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
        if not list_versions(store, path):
            raise NotFound(f"no table at {path}")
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

    def scan(self, version: Version | None = None) -> pa.Table:
        snap = self.snapshot(version)
        parts = [self._read(p) for p in snap.files]
        return pa.concat_tables([schema_to_arrow(snap.metadata.schema).empty_table(), *parts])

    def snapshot(self, version: Version | None = None) -> Snapshot:
        if version is not None:
            return load_snapshot(self.store, self.path, version)
        cached = self._latest
        latest = (
            load_snapshot(self.store, self.path)
            if cached is None
            else catch_up(self.store, self.path, cached)[0]
        )
        self._latest = latest
        return latest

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
        return commit(self.store, self.path, txn, self.clock, self.retry)

    def _read(self, path: str) -> pa.Table:
        return pq.read_table(pa.BufferReader(self.store.get(data_key(self.path, path))))

    def _write(self, data: pa.Table, schema: pa.Schema) -> Add:
        sink = pa.BufferOutputStream()
        pq.write_table(data.cast(schema), sink)
        parquet = sink.getvalue().to_pybytes()
        path = new_data_path()
        self.store.put(data_key(self.path, path), parquet)
        return Add(path, len(parquet))
