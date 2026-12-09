from __future__ import annotations

import uuid
from collections.abc import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from lakelog.actions import (
    Action,
    Add,
    Clock,
    Commit,
    CommitInfo,
    Metadata,
    Protocol,
    Version,
    schema_from_arrow,
    schema_to_arrow,
    walk,
    wall_ms,
)
from lakelog.commit import Transaction, check_writable, commit
from lakelog.errors import NotFound, SchemaMismatch
from lakelog.log import data_key, list_versions, load_snapshot, new_data_path, read_commits
from lakelog.replay import Snapshot, replay
from lakelog.store import ObjectStore


class Table:
    def __init__(self, store: ObjectStore, path: str, clock: Clock) -> None:
        self.store = store
        self.path = path
        self.clock = clock

    @classmethod
    def create(cls, store: ObjectStore, path: str, schema: pa.Schema, *, clock: Clock = wall_ms) -> Table:
        fields = schema_from_arrow(schema)
        metadata = Metadata(uuid.uuid4().hex, fields, max((f.id for f in walk(fields)), default=0) + 1)
        commit(store, path, Transaction(None, (Protocol(1, 1), metadata), "create"), clock)
        return cls(store, path, clock)

    @classmethod
    def open(cls, store: ObjectStore, path: str, *, clock: Clock = wall_ms) -> Table:
        if not list_versions(store, path):
            raise NotFound(f"no table at {path}")
        return cls(store, path, clock)

    def append(self, data: pa.Table) -> Version:
        read = self.snapshot()
        check_writable(read)
        schema = schema_to_arrow(read.metadata.schema)
        if data.schema != schema:
            raise SchemaMismatch(f"append schema differs from the table schema:\n{data.schema}\n!=\n{schema}")
        actions: tuple[Action, ...] = ()
        if data.num_rows:
            sink = pa.BufferOutputStream()
            pq.write_table(data.cast(schema), sink)
            parquet = sink.getvalue().to_pybytes()
            path = new_data_path()
            self.store.put(data_key(self.path, path), parquet)
            actions = (Add(path, len(parquet)),)
        return commit(self.store, self.path, Transaction(read, actions, "append"), self.clock)

    def scan(self, version: Version | None = None) -> pa.Table:
        snap = self.snapshot(version)
        parts = [pq.read_table(pa.BufferReader(self.store.get(data_key(self.path, p)))) for p in snap.files]
        return pa.concat_tables([schema_to_arrow(snap.metadata.schema).empty_table(), *parts])

    def snapshot(self, version: Version | None = None) -> Snapshot:
        return load_snapshot(self.store, self.path, version)

    def history(self) -> list[tuple[Version, CommitInfo]]:
        seen: list[tuple[Version, CommitInfo]] = []

        versions = list_versions(self.store, self.path)
        if not versions:
            raise NotFound(f"no commits under {self.path}/_log/")

        def recorded() -> Iterator[tuple[Version, Commit]]:
            for version, c in read_commits(self.store, self.path, versions):
                seen.append((version, c.info))
                yield version, c

        replay(recorded())
        return seen[::-1]
