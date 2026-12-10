from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Iterable, Iterator, Sequence
from typing import overload

import pyarrow as pa
import pyarrow.parquet as pq

from lakelog.actions import (
    Action,
    Add,
    Clock,
    Commit,
    CommitInfo,
    Field,
    Metadata,
    Primitive,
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
from lakelog.stats import Filter, expression, file_stats, may_match, resolve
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
        _check_names(schema)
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

    def add_column(self, name: str, type: pa.DataType) -> Version:
        read = self.snapshot()
        check_writable(read)
        column = pa.schema([pa.field(name, type)])
        _check_names(column)
        meta = read.metadata
        added = schema_from_arrow(column, first=meta.next_field_id)
        new = Metadata(meta.table_id, meta.schema + added, meta.next_field_id + len(list(walk(added))))
        return self._evolve(read, (new,), "add_column")

    def rename_column(self, column: str, new_name: str) -> Version:
        read = self.snapshot()
        check_writable(read)
        _check_names([pa.field(new_name, pa.null())])
        meta = read.metadata
        new = Metadata(meta.table_id, _renamed(meta.schema, column.split("."), new_name), meta.next_field_id)
        if new == meta:
            raise ValueError(f"{column!r} is already named {new_name!r}")
        bump = read.protocol.min_writer_version < 2
        return self._evolve(read, (Protocol(1, 2), new) if bump else (new,), "rename_column")

    def delete_where(self, filter: Filter, *, isolation: Isolation = "write_serializable") -> Version | None:
        read = self.snapshot()
        check_writable(read)
        terms = resolve(filter, read.metadata.schema)
        hits = expression(terms)
        schema = schema_to_arrow(read.metadata.schema)
        survivors = [p for p in sorted(read.files) if may_match(read.files[p].stats, terms)]
        actions: list[Action] = []
        for path in survivors:
            rows = self._read(path, schema)
            hit, keep = rows.filter(hits), rows.filter(~hits | hits.is_null())
            assert hit.num_rows + keep.num_rows == rows.num_rows, f"{path}: filter split lost rows"
            if hit.num_rows:
                actions += [Remove(path), self._write(keep, schema)] if keep.num_rows else [Remove(path)]
        if not actions:
            return None
        # A pruned file holds no match, so a winner removing it cannot change this delete (02 M4 row).
        return self._commit(
            Transaction(
                read,
                tuple(actions),
                "delete",
                frozenset(survivors),
                lambda add: may_match(add.stats, terms),
                isolation,
            )
        )

    def scan(
        self, version: Version | None = None, *, as_of: int | None = None, filter: Filter | None = None
    ) -> pa.Table:
        snap = self.snapshot(version, as_of=as_of)
        terms = None if filter is None else resolve(filter, snap.metadata.schema)
        schema = schema_to_arrow(snap.metadata.schema)
        paths = [p for p in sorted(snap.files) if terms is None or may_match(snap.files[p].stats, terms)]
        rows = pa.concat_tables([schema.empty_table(), *(self._read(p, schema) for p in paths)])
        return rows if terms is None else rows.filter(expression(terms))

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

    def _evolve(self, read: Snapshot, actions: tuple[Action, ...], operation: str) -> Version:
        version = self._commit(Transaction(read, actions, operation))
        assert version is not None
        return version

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

    def _read(self, path: str, schema: pa.Schema) -> pa.Table:
        rows = pq.read_table(pa.BufferReader(self.store.get(data_key(self.path, path))))
        if rows.schema.equals(schema, check_metadata=True):
            return rows
        try:
            batches = [
                pa.RecordBatch.from_arrays(_project(b.columns, b.schema, schema, b.num_rows), schema=schema)
                for b in rows.to_batches()
            ]
        except CorruptTable as e:
            raise CorruptTable(f"{path}: {e}") from None
        return pa.Table.from_batches(batches, schema)

    def _write(self, data: pa.Table, schema: pa.Schema) -> Add:
        if not data.schema.equals(schema):  # a struct cast matches children by name and null-fills the rest
            raise SchemaMismatch(f"write schema differs from the table schema:\n{data.schema}\n!=\n{schema}")
        data = data.cast(schema)
        sink = pa.BufferOutputStream()
        pq.write_table(data, sink)
        parquet = sink.getvalue().to_pybytes()
        path = new_data_path()
        self.store.put(data_key(self.path, path), parquet)
        return Add(path, len(parquet), file_stats(data, schema))


def _check_names(fields: Iterable[pa.Field]) -> None:
    for f in fields:
        if f.name == "" or "." in f.name:
            raise ValueError(f"field name {f.name!r} is empty or holds a '.'")
        if pa.types.is_struct(f.type):
            _check_names(f.type.fields)


def _renamed(fields: Primitive | tuple[Field, ...], path: list[str], new_name: str) -> tuple[Field, ...]:
    name, *rest = path
    if not isinstance(fields, tuple) or (found := next((f for f in fields if f.name == name), None)) is None:
        raise ValueError(f"no field {name!r} to rename")
    kind = _renamed(found.type, rest, new_name) if rest else found.type
    new = dataclasses.replace(found, name=found.name if rest else new_name, type=kind)
    return tuple(new if f is found else f for f in fields)


def _field_id(f: pa.Field) -> int:
    raw = (f.metadata or {}).get(b"PARQUET:field_id", b"")
    if not raw.isdigit():
        raise CorruptTable(f"column {f.name!r} has no integer PARQUET:field_id ({raw!r})")
    return int(raw)


def _project(
    arrays: Sequence[pa.Array],
    fields: Iterable[pa.Field],
    targets: Iterable[pa.Field],
    n: int,
    top: bool = True,
) -> list[pa.Array]:
    found = {_field_id(f): (f, a) for f, a in zip(fields, arrays, strict=True)}
    if len(found) < len(arrays):
        raise CorruptTable("two columns share a field id")
    by_id = {_field_id(t): t for t in targets}
    if extra := found.keys() - by_id.keys():
        raise CorruptTable(f"field ids {sorted(extra)} are not in the table schema")
    projected = []
    for id, target in by_id.items():
        if id not in found:
            if not (top and target.nullable):  # only a top-level nullable column is ever added (04 section 1)
                raise CorruptTable(f"field id {id} ({target.name!r}) is missing from the file")
            projected.append(pa.nulls(n, target.type))
            continue
        f, a = found[id]
        if pa.types.is_struct(f.type) and pa.types.is_struct(target.type):
            children = _project(
                [a.field(i) for i in range(a.type.num_fields)], f.type, target.type, n, top=False
            )
            projected.append(pa.StructArray.from_arrays(children, fields=list(target.type), mask=a.is_null()))
        elif f.type == target.type:
            projected.append(a)
        else:
            raise CorruptTable(f"field id {id} is {f.type} in the file, {target.type} in the schema")
    return projected
