import random
from dataclasses import dataclass

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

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
from lakelog.replay import Snapshot, replay

pytestmark = pytest.mark.timeout(600)

PRIMITIVES: tuple[Primitive, ...] = ("string", "int64", "bool")
gaps = st.integers(1, 1000)
sizes = st.integers(0, 10**9)


@dataclass(frozen=True)
class State:
    timestamp_ms: int
    metadata: Metadata
    files: dict[str, Add]
    tombstones: dict[str, int]
    txns: dict[str, Txn]


def assert_matches(snap: Snapshot, version: int, state: State) -> None:
    assert snap.version == version
    assert snap.timestamp_ms == state.timestamp_ms
    assert snap.protocol == Protocol(1, 1)
    assert snap.metadata == state.metadata
    assert dict(snap.files) == state.files
    assert dict(snap.tombstones) == state.tombstones
    assert dict(snap.txns) == state.txns


class ReplayModel(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.log: list[tuple[Version, Commit]] = []
        self.states: list[State] = []
        self.files: dict[str, Add] = {}
        self.tombstones: dict[str, int] = {}
        self.txns: dict[str, Txn] = {}
        self.metadata = Metadata("t", (Field(1, "c1", "string", True),), 2)
        self.ts = 1000
        self.fresh = 0
        self.write(0, [Protocol(1, 1), self.metadata], "create")
        self.record()

    def new_path(self) -> str:
        self.fresh += 1
        return f"data/{self.fresh}.parquet"

    def write(self, gap: int, actions: list[Action], operation: str = "append") -> int:
        self.ts += gap
        staged = Commit(CommitInfo(self.ts, operation, f"c{len(self.log)}"), tuple(actions))
        wire = encode_commit(staged)
        decoded = decode_commit(wire)
        assert decoded == staged
        assert encode_commit(decoded) == wire
        self.log.append((Version(len(self.log)), decoded))
        return self.ts

    def record(self) -> None:
        self.states.append(
            State(self.ts, self.metadata, dict(self.files), dict(self.tombstones), dict(self.txns))
        )

    @rule(n=st.integers(0, 3), gap=gaps, data=st.data())
    def append(self, n: int, gap: int, data: st.DataObject) -> None:
        paths: list[str] = []
        for _ in range(n):
            reusable = sorted(set(self.tombstones) - set(paths))
            reuse = bool(reusable) and data.draw(st.booleans())
            paths.append(data.draw(st.sampled_from(reusable)) if reuse else self.new_path())
        adds = [Add(p, data.draw(sizes)) for p in paths]
        self.write(gap, list(adds))
        for add in adds:
            self.files[add.path] = add
            self.tombstones.pop(add.path, None)
        self.record()

    @precondition(lambda self: self.files)
    @rule(gap=gaps, data=st.data())
    def remove_live(self, gap: int, data: st.DataObject) -> None:
        paths = data.draw(st.lists(st.sampled_from(sorted(self.files)), min_size=1, max_size=3, unique=True))
        ts = self.write(gap, [Remove(p) for p in paths])
        for p in paths:
            del self.files[p]
            self.tombstones[p] = ts
        self.record()

    @rule(gap=gaps, data=st.data())
    def remove_not_live(self, gap: int, data: st.DataObject) -> None:
        candidates = [self.new_path(), *sorted(self.tombstones)]
        paths = data.draw(st.lists(st.sampled_from(candidates), min_size=1, max_size=3, unique=True))
        self.write(gap, [Remove(p) for p in paths])
        self.record()

    @precondition(lambda self: self.files)
    @rule(gap=gaps, data=st.data())
    def rewrite(self, gap: int, data: st.DataObject) -> None:
        paths = data.draw(st.lists(st.sampled_from(sorted(self.files)), min_size=1, max_size=3, unique=True))
        merged = Add(self.new_path(), data.draw(sizes))
        ts = self.write(gap, [*(Remove(p) for p in paths), merged])
        for p in paths:
            del self.files[p]
            self.tombstones[p] = ts
        self.files[merged.path] = merged
        self.record()

    @rule(gap=gaps, kind=st.sampled_from(PRIMITIVES))
    def set_metadata(self, gap: int, kind: Primitive) -> None:
        new_id = self.metadata.next_field_id
        column = Field(new_id, f"c{new_id}", kind, True)
        self.metadata = Metadata("t", (*self.metadata.schema, column), new_id + 1)
        self.write(gap, [self.metadata], "evolve")
        self.record()

    @rule(
        gap=gaps, app=st.sampled_from(["a", "b"]), version=st.integers(0, 100), cursor=st.none() | st.text()
    )
    def txn(self, gap: int, app: str, version: int, cursor: str | None) -> None:
        txn = Txn(app, version, cursor)
        self.write(gap, [txn])
        self.txns[app] = txn
        self.record()

    @rule(data=st.data())
    def time_travel(self, data: st.DataObject) -> None:
        v = data.draw(st.integers(0, len(self.log) - 1))
        assert_matches(replay(self.log[: v + 1]), v, self.states[v])

    @rule(rnd=st.randoms(use_true_random=False))
    def action_order_inside_a_commit_does_not_matter(self, rnd: random.Random) -> None:
        shuffled = [(v, Commit(c.info, tuple(rnd.sample(c.actions, len(c.actions))))) for v, c in self.log]
        assert replay(shuffled) == replay(self.log)

    @invariant()
    def replay_of_the_decoded_log_equals_the_model(self) -> None:
        snap = replay(iter(self.log))
        assert_matches(snap, len(self.log) - 1, self.states[-1])
        assert replay(self.log) == snap


ReplayModel.TestCase.settings = settings(max_examples=1000, stateful_step_count=20, deadline=None)
TestReplayModel = ReplayModel.TestCase
