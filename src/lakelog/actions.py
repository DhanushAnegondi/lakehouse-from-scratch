from __future__ import annotations

import dataclasses
import itertools
import json
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any, Literal, NewType, cast, get_args, get_type_hints

import pyarrow as pa

from lakelog.errors import CorruptTable, UnsupportedProtocol

Version = NewType("Version", int)
Clock = Callable[[], int]
Primitive = Literal["string", "int64", "bool"]
PRIMITIVES: tuple[Primitive, ...] = get_args(Primitive)


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


@dataclass(frozen=True, slots=True)
class Field:
    id: int
    name: str
    type: Primitive | tuple[Field, ...]
    nullable: bool

    def __post_init__(self) -> None:
        _arrow_safe(self.name)
        if self.id < 1:
            raise ValueError(f"field {self.name!r}: id {self.id} must be at least 1")
        if self.type == () or (not isinstance(self.type, tuple) and self.type not in PRIMITIVES):
            raise ValueError(
                f"field {self.name!r}: type {self.type!r} is not a non-empty struct or in {PRIMITIVES}"
            )


def _arrow_safe(*texts: str | None, ints: tuple[int, ...] = ()) -> None:
    for text in texts:
        if isinstance(text, str):  # a wrong type is left to write_commit's round trip
            text.encode()  # UnicodeEncodeError (a ValueError) for a lone surrogate
    if any(isinstance(i, int) and not -(2**63) <= i < 2**63 for i in ints):
        raise ValueError(f"{ints} do not all fit in int64")


def _inside_table(path: str) -> None:
    parts = path.split("/")
    if parts[0] != "data" or len(parts) < 2 or any(p in ("", ".", "..") for p in parts) or "\x00" in path:
        raise ValueError(f"path {path!r} must be data/<name> with no NUL, empty, '.' or '..' segment")


@dataclass(frozen=True, slots=True)
class Add:
    path: str
    size: int
    stats: str | None = None
    data_change: bool = True

    def __post_init__(self) -> None:
        _inside_table(self.path)
        _arrow_safe(self.path, self.stats, ints=(self.size,))
        if self.size < 0:
            raise ValueError(f"add {self.path!r}: size {self.size} is negative")


@dataclass(frozen=True, slots=True)
class Remove:
    path: str
    data_change: bool = True

    def __post_init__(self) -> None:
        _inside_table(self.path)
        _arrow_safe(self.path)


@dataclass(frozen=True, slots=True)
class Metadata:
    table_id: str
    schema: tuple[Field, ...]
    next_field_id: int

    def __post_init__(self) -> None:
        _arrow_safe(self.table_id)
        ids = [f.id for f in walk(self.schema)]
        structs = [self.schema, *(f.type for f in walk(self.schema) if isinstance(f.type, tuple))]
        if _has_duplicates(ids) or any(_has_duplicates([f.name for f in s]) for s in structs):
            raise ValueError(f"schema has a duplicate field id or a duplicate name in one struct: {ids}")
        if self.next_field_id < 1 or any(i >= self.next_field_id for i in ids):
            raise ValueError(f"field ids {ids} must all be below next_field_id {self.next_field_id}")


@dataclass(frozen=True, slots=True)
class Protocol:
    min_reader_version: int
    min_writer_version: int

    def __post_init__(self) -> None:
        _arrow_safe(ints=(self.min_reader_version, self.min_writer_version))
        if min(self.min_reader_version, self.min_writer_version) < 1:
            raise ValueError(f"protocol versions must be at least 1: {self}")


@dataclass(frozen=True, slots=True)
class Txn:
    app_id: str
    version: int
    cursor: str | None = None

    def __post_init__(self) -> None:
        _arrow_safe(self.app_id, self.cursor, ints=(self.version,))
        if self.version < 0:
            raise ValueError(f"txn {self.app_id!r}: version {self.version} is negative")


@dataclass(frozen=True, slots=True)
class Unknown:
    tag: str


@dataclass(frozen=True, slots=True)
class CommitInfo:
    timestamp_ms: int
    operation: str
    commit_id: str
    read_version: int | None = None

    def __post_init__(self) -> None:
        _arrow_safe(self.commit_id, ints=(self.timestamp_ms,))


Action = Add | Remove | Metadata | Protocol | Txn


@dataclass(frozen=True, slots=True)
class Commit:
    info: CommitInfo
    actions: tuple[Action | Unknown, ...]

    def __post_init__(self) -> None:
        paths = [a.path for a in self.actions if isinstance(a, Add | Remove)]
        apps = [a.app_id for a in self.actions if isinstance(a, Txn)]
        singletons = [type(a) for a in self.actions if isinstance(a, Metadata | Protocol)]
        if _has_duplicates(paths) or _has_duplicates(apps) or _has_duplicates(singletons):
            raise ValueError(
                "a commit holds one action per path, one Txn per app_id, one Metadata, one Protocol"
            )


def _has_duplicates(items: list[Any]) -> bool:
    return len(set(items)) != len(items)


def walk(schema: Iterable[Field]) -> Iterator[Field]:
    for f in schema:
        yield f
        if isinstance(f.type, tuple):
            yield from walk(f.type)


def schema_from_arrow(schema: pa.Schema, first: int = 1) -> tuple[Field, ...]:
    ids = itertools.count(first)

    def convert(fields: Iterable[pa.Field]) -> tuple[Field, ...]:
        return tuple(
            Field(
                next(ids),
                f.name,
                convert(f.type.fields) if pa.types.is_struct(f.type) else cast(Primitive, str(f.type)),
                f.nullable,
            )
            for f in fields
        )

    return convert(schema)


def _parents(schema: tuple[Field, ...], parent: int | None = None) -> dict[int, tuple[int | None, Field]]:
    found: dict[int, tuple[int | None, Field]] = {}
    for f in schema:
        found[f.id] = (parent, f)
        if isinstance(f.type, tuple):
            found |= _parents(f.type, f.id)
    return found


def check_evolution(old: Metadata, new: Metadata) -> None:
    if new.table_id != old.table_id or new.next_field_id < old.next_field_id:
        raise ValueError(f"schema change keeps table_id and never lowers next_field_id: {old} -> {new}")
    before, after = _parents(old.schema), _parents(new.schema)
    for id, (parent, f) in before.items():
        if id not in after:
            raise ValueError(f"field {f.name!r} (id {id}) cannot be dropped")
        new_parent, g = after[id]
        # A struct compares by kind only: its type tuple holds child names, which a rename changes.
        kind = isinstance(f.type, tuple) or f.type
        if (new_parent, g.nullable, isinstance(g.type, tuple) or g.type) != (parent, f.nullable, kind):
            raise ValueError(f"field id {id} changed parent, nullability or type: {f} -> {g}")
    for id in after.keys() - before.keys():
        parent, g = after[id]
        if id < old.next_field_id or parent in before or not g.nullable:
            raise ValueError(f"new field {g}: nullable, not inside an old struct, id >= {old.next_field_id}")


def schema_to_arrow(schema: tuple[Field, ...]) -> pa.Schema:
    def convert(f: Field) -> pa.Field:
        kind = (
            pa.struct([convert(c) for c in f.type])
            if isinstance(f.type, tuple)
            else pa.type_for_alias(f.type)
        )
        return pa.field(f.name, kind, f.nullable, metadata={b"PARQUET:field_id": str(f.id).encode()})

    return pa.schema([convert(f) for f in schema])


FLAT: dict[str, type[Add | Remove | Protocol | Txn]] = dict(
    add=Add, remove=Remove, protocol=Protocol, txn=Txn
)
TAGS: dict[type, str] = {cls: tag for tag, cls in FLAT.items()} | {Metadata: "metadata"}


def _field_json(f: Field) -> dict[str, Any]:
    kind = {"struct": [_field_json(c) for c in f.type]} if isinstance(f.type, tuple) else f.type
    return {"id": f.id, "name": f.name, "nullable": f.nullable, "type": kind}


def _action_json(a: Action | Unknown) -> dict[str, Any]:
    if isinstance(a, Metadata):
        fields = [_field_json(f) for f in a.schema]
        return {"next_field_id": a.next_field_id, "schema": {"fields": fields}, "table_id": a.table_id}
    return _flat_json(a)


def _flat_json(a: Add | Remove | Protocol | Txn | Unknown | CommitInfo) -> dict[str, Any]:
    # A field equal to its declared default is left out, so M1 commits keep their bytes.
    fields = dataclasses.fields(a)
    return {f.name: v for f in fields if (type(v := getattr(a, f.name)), v) != (type(f.default), f.default)}


def metadata_json(m: Metadata) -> str:
    return json.dumps(_action_json(m), sort_keys=True, separators=(",", ":"))


def metadata_from_json(text: str) -> Metadata:
    return _metadata(json.loads(text, object_pairs_hook=_unique_keys))


def encode_commit(commit: Commit) -> bytes:
    lines = [("commit_info", _flat_json(commit.info))]
    lines += [(TAGS[type(a)], _action_json(a)) for a in commit.actions]
    return b"".join(
        json.dumps({tag: body}, sort_keys=True, separators=(",", ":")).encode() + b"\n" for tag, body in lines
    )


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError(f"duplicate key in {[k for k, _ in pairs]}")
    return found


def _tagged(line: bytes) -> tuple[str, Any]:
    [(tag, body)] = json.loads(line, object_pairs_hook=_unique_keys).items()
    return tag, body


def _typed(value: Any, *types: type) -> Any:
    if type(value) not in types:
        raise ValueError(f"{value!r} is not {' | '.join(t.__name__ for t in types)}")
    return value


HINTS: dict[type, dict[str, Any]] = {
    cls: get_type_hints(cls) for cls in (Add, Remove, Protocol, Txn, CommitInfo)
}


def _flat[T: Add | Remove | Protocol | Txn | CommitInfo](cls: type[T], body: Any) -> T:
    hints = HINTS[cls]
    return cls(
        **{
            name: _typed(body[name], *(get_args(hints[name]) or (hints[name],)))
            for name in hints
            if name in _typed(body, dict)
        }
    )


def _field(d: Any) -> Field:
    kind = _typed(d["type"], str, dict)
    return Field(
        _typed(d["id"], int),
        _typed(d["name"], str),
        tuple(map(_field, _typed(kind["struct"], list))) if isinstance(kind, dict) else kind,
        _typed(d["nullable"], bool),
    )


def _metadata(body: Any) -> Metadata:
    schema = tuple(map(_field, _typed(body["schema"]["fields"], list)))
    return Metadata(_typed(body["table_id"], str), schema, _typed(body["next_field_id"], int))


def _action(tag: str, body: Any) -> Action | Unknown:
    if tag == "metadata":
        return _metadata(body)
    return _flat(FLAT[tag], body) if tag in FLAT else Unknown(tag)


def decode_commit(data: bytes) -> Commit:
    try:
        lines = [_tagged(line) for line in data.splitlines()]
        for tag, body in lines:
            if tag == "protocol" and (reader := _flat(Protocol, body).min_reader_version) > 1:
                raise UnsupportedProtocol(f"commit needs reader version {reader}; lakelog reads version 1")
        (tag, body), *rest = lines
        if tag != "commit_info":
            raise ValueError(f"first line is {tag!r}, not commit_info")
        return Commit(_flat(CommitInfo, body), tuple(_action(t, b) for t, b in rest))
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError) as e:
        raise CorruptTable(f"undecodable commit: {e!r}") from e
