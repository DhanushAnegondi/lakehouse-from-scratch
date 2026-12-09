import itertools

import pyarrow as pa
import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from lakelog.actions import Version
from lakelog.replay import Snapshot
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import Clock

pytestmark = pytest.mark.timeout(600)

SCHEMA = pa.schema([("x", pa.int64())])


class TableModel(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.clock = Clock(0)
        self.table = Table.create(MemoryStore(), "t", SCHEMA, clock=self.clock)
        self.rows: list[list[int]] = [[]]
        self.pinned: dict[int, Snapshot] = {0: self.table.snapshot()}

    @rule(xs=st.lists(st.integers(-(2**63), 2**63 - 1), max_size=5), now=st.integers(0, 20))
    def append(self, xs: list[int], now: int) -> None:
        self.clock.now = now
        version = self.table.append(pa.table({"x": pa.array(xs, pa.int64())}))
        assert version == len(self.rows)
        self.rows.append(self.rows[-1] + xs)
        self.pinned[version] = self.table.snapshot(Version(version))

    @rule(data=st.data())
    def scan_any_version(self, data: st.DataObject) -> None:
        v = data.draw(st.integers(0, len(self.rows) - 1))
        assert sorted(self.table.scan(Version(v)).column("x").to_pylist()) == sorted(self.rows[v])

    @invariant()
    def pinned_snapshots_never_change(self) -> None:
        for v, snap in self.pinned.items():
            assert self.table.snapshot(Version(v)) == snap

    @invariant()
    def commit_timestamps_strictly_increase(self) -> None:
        stamps = [info.timestamp_ms for _, info in reversed(self.table.history())]
        assert all(a < b for a, b in itertools.pairwise(stamps))


TableModel.TestCase.settings = settings(max_examples=100, stateful_step_count=10, deadline=None)
TestTableModel = TableModel.TestCase
