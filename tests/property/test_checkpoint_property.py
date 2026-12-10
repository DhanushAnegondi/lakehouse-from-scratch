import json
from collections.abc import Callable, Iterator
from functools import partial

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lakelog.actions import (
    Action,
    Add,
    Commit,
    CommitInfo,
    Field,
    Metadata,
    Primitive,
    Protocol,
    Remove,
    Txn,
    Version,
    decode_commit,
    encode_commit,
)
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.errors import CorruptTable, NotFound, UnsupportedProtocol
from lakelog.log import load_snapshot
from lakelog.replay import Snapshot, replay
from lakelog.store import MemoryStore
from tests.builders import put_commit
from tests.checkpoints import K, ckpt_key, pointer_key

pytestmark = pytest.mark.timeout(600)

POOL = [*(f"data/{c}" for c in "abcdef"), "data/été", "data/d/\U0001f600"]
KINDS: tuple[Primitive, ...] = ("string", "int64", "bool")
sizes = st.integers(0, 2**63 - 1)
texts = st.text(max_size=6)
UNKNOWN = b'{"domain_metadata":{"domain":"x"}}\n'
READER_TWO = b'{"protocol":{"min_reader_version":2,"min_writer_version":2}}\n'
Outcome = Snapshot | type[Exception]


@st.composite
def logs(draw: st.DrawFn) -> list[bytes]:
    meta = Metadata("t", (Field(1, "c1", "string", True),), 2)
    ts = 1000
    wires = [encode_commit(Commit(CommitInfo(ts, "create", "c0"), (Protocol(1, 1), meta)))]
    for v in range(1, draw(st.integers(0, 3 * K + 5)) + 1):
        ts += draw(st.integers(1, 1000))
        actions: list[Action] = []
        for path in draw(st.lists(st.sampled_from(POOL), max_size=4, unique=True)):
            adds = draw(st.booleans())
            actions.append(
                Add(path, draw(sizes), draw(st.none() | texts), draw(st.booleans()))
                if adds
                else Remove(path, draw(st.booleans()))
            )
        if draw(st.integers(0, 5)) == 0:
            n = meta.next_field_id
            deep = Field(n + 2, "z", (Field(n + 3, "é", draw(st.sampled_from(KINDS)), True),), True)
            column = Field(n, f"s{n}", (Field(n + 1, "x", draw(st.sampled_from(KINDS)), True), deep), True)
            meta = Metadata("t", (*meta.schema, column), n + 4)
            actions.append(meta)
        for app in draw(st.lists(st.sampled_from(["a", "b", "é"]), max_size=2, unique=True)):
            actions.append(Txn(app, draw(sizes), draw(st.none() | texts)))
        wire = encode_commit(Commit(CommitInfo(ts, "append", f"c{v}"), tuple(actions)))
        rare = draw(st.integers(0, 60))
        wires.append(wire + (UNKNOWN if rare == 0 else READER_TWO if rare == 1 else b""))
    return wires


def decoded(wires: list[bytes]) -> Iterator[tuple[Version, Commit]]:
    return ((Version(v), decode_commit(w)) for v, w in enumerate(wires))


def outcome(load: Callable[[], Snapshot]) -> Outcome:
    try:
        return load()
    except (CorruptTable, UnsupportedProtocol, NotFound) as e:
        return type(e)


@settings(max_examples=200, deadline=None)
@given(wires=logs(), extra=st.sets(st.integers(0, 3 * K + 5)), at=st.none() | st.integers(0, 3 * K + 5))
def test_checkpoint_n_plus_the_tail_equals_a_full_replay_at_every_version(
    wires: list[bytes], extra: set[int], at: int | None
) -> None:
    expected = [outcome(partial(replay, decoded(wires[: n + 1]))) for n in range(len(wires))]
    store = MemoryStore()
    for v, wire in enumerate(wires):
        put_commit(store, "t", v, wire)
    written = []
    for n, snap in enumerate(expected):
        if not isinstance(snap, Snapshot):
            continue
        commit_id = decode_commit(wires[n]).info.commit_id
        data = encode_checkpoint(snap, commit_id)
        assert encode_checkpoint(snap, commit_id) == data
        base, found_id = decode_checkpoint(data)
        assert (base, found_id) == (snap, commit_id)
        tail = ((Version(v), decode_commit(w)) for v, w in enumerate(wires) if v > n)
        assert outcome(partial(replay, tail, base)) == expected[-1]
        if n % K == 0 or n in extra:
            store.put(ckpt_key("t", n), data)
            written.append(n)
    if at in written:
        store.put(pointer_key("t"), json.dumps({"version": at}).encode())
    for n in range(len(wires)):
        assert outcome(partial(load_snapshot, store, "t", Version(n))) == expected[n], f"version {n}"
    assert outcome(partial(load_snapshot, store, "t")) == expected[-1]
