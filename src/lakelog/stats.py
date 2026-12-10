import functools
import json
import operator
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from typing import Any, Literal, get_args

import pyarrow as pa
import pyarrow.compute as pc

from lakelog.actions import Field, Primitive

Op = Literal["==", "!=", "<", "<=", ">", ">=", "in", "is_null"]
Filter = Sequence[tuple[str, Op, Any]]
MIN64, MAX64 = -(2**63), 2**63 - 1
PREFIX = 32  # code points kept in a string bound; floor 24, the length of meta.dt (04-schema-stats section 5)


@dataclass(frozen=True, slots=True)
class Term:
    path: tuple[str, ...]
    id: int
    op: Op
    value: Any


def _leaf(path: Any, schema: tuple[Field, ...]) -> tuple[int, Primitive]:
    fields, found = schema, None
    for name in path.split(".") if type(path) is str else [None]:
        found = next((f for f in fields if f.name == name), None)
        if found is None:
            raise ValueError(f"filter path {path!r} names no field")
        fields = found.type if isinstance(found.type, tuple) else ()
    if found is None or isinstance(found.type, tuple):
        raise ValueError(f"filter path {path!r} is not a leaf")
    return found.id, found.type


def _fits(value: Any, kind: Primitive) -> bool:
    if kind == "int64":
        return type(value) is int and MIN64 <= value <= MAX64
    if kind == "string":  # a lone surrogate has no UTF-8 form, so Arrow could not compare it
        return type(value) is str and not any("\ud800" <= c <= "\udfff" for c in value)
    return type(value) is bool


def resolve(filter: Filter, schema: tuple[Field, ...]) -> tuple[Term, ...]:
    if not isinstance(filter, Sequence) or isinstance(filter, str) or not filter:
        raise ValueError(f"a filter is a non-empty list of (path, op, value) terms, not {filter!r}")
    terms = []
    for term in filter:
        if not isinstance(term, tuple | list) or len(term) != 3:
            raise ValueError(f"filter term {term!r} is not (path, op, value)")
        path, op, value = term
        id, kind = _leaf(path, schema)
        if op == "in":
            ok = (
                isinstance(value, Sequence)
                and not isinstance(value, str | bytes | bytearray)
                and len(value) > 0
            )
            value = tuple(value) if ok else ()
            ok = ok and all(_fits(v, kind) for v in value)
        else:
            ok = value is None if op == "is_null" else op in get_args(Op) and _fits(value, kind)
        if not ok:
            raise ValueError(f"filter term {term!r} does not fit {kind} field {path!r}")
        terms.append(Term(tuple(path.split(".")), id, op, value))
    return tuple(terms)


OPS: dict[Op, Callable[[pc.Expression, Any], pc.Expression]] = {
    "==": operator.eq,
    "!=": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
    "in": lambda e, v: e.isin(list(v)),
    "is_null": lambda e, _: e.is_null(),
}


def expression(terms: tuple[Term, ...]) -> pc.Expression:
    return functools.reduce(operator.and_, (OPS[t.op](pc.field(*t.path), t.value) for t in terms))


def _upper(s: str) -> str | None:
    """A bound above every string that starts with s[:PREFIX]; s itself when nothing is cut."""
    if len(s) <= PREFIX:
        return s
    head = s[:PREFIX]
    while head and head[-1] == "\U0010ffff":
        head = head[:-1]
    if not head:
        return None
    last = ord(head[-1])
    return head[:-1] + chr(0xE000 if last == 0xD7FF else last + 1)  # never step into the surrogates


def _leaves(
    columns: Iterable[pa.ChunkedArray], fields: Iterable[pa.Field]
) -> Iterator[tuple[str, pa.ChunkedArray]]:
    for column, field in zip(columns, fields, strict=True):
        if pa.types.is_struct(field.type):
            yield from _leaves(column.flatten(), field.type)  # flatten merges the parent's nulls
        else:
            yield field.metadata[b"PARQUET:field_id"].decode(), column


def file_stats(data: pa.Table, schema: pa.Schema) -> str:
    stats: dict[str, Any] = {"num_records": data.num_rows, "null_count": {}, "min": {}, "max": {}}
    for id, column in _leaves(data.columns, schema):
        stats["null_count"][id] = column.null_count
        bounds = pc.min_max(column).as_py()
        low, high = bounds["min"], bounds["max"]
        if isinstance(low, str):
            low, high = low[:PREFIX], _upper(high)
        if low is not None:
            stats["min"][id] = low
        if high is not None:
            stats["max"][id] = high
    return json.dumps(stats, separators=(",", ":"))


def _rules_out(term: Term, stats: dict[str, Any]) -> bool:
    def known(part: str, kind: type) -> Any:
        found = stats.get(part)
        value = found.get(str(term.id)) if isinstance(found, dict) else None
        return value if type(value) is kind else None

    n, nulls = stats.get("num_records"), known("null_count", int)
    if term.op == "is_null":
        return bool(nulls == 0)
    if type(n) is int and nulls == n:
        return True  # null rows match no comparison
    values = term.value if term.op == "in" else (term.value,)
    low, high = known("min", type(values[0])), known("max", type(values[0]))
    v = term.value
    match term.op:
        case "==" | "in":
            return all((low is not None and low > x) or (high is not None and high < x) for x in values)
        case "!=":
            return low is not None and low == high == v  # min == max only when both are exact
        case "<":
            return low is not None and low >= v
        case "<=":
            return low is not None and low > v
        case ">":
            return high is not None and high <= v
        case _:
            return high is not None and high < v


def may_match(stats: str | None, terms: tuple[Term, ...]) -> bool:
    """False only when one term proves no row of the file matches; absent or malformed stats may match."""
    try:
        parsed = json.loads(stats) if stats is not None else None
    except (RecursionError, ValueError):
        return True
    return not isinstance(parsed, dict) or not any(_rules_out(t, parsed) for t in terms)
