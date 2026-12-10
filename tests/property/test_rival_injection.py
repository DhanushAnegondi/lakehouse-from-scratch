from collections.abc import Callable

import pyarrow.compute as pc
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from lakelog.actions import Txn
from lakelog.commit import RetryPolicy, Transaction, commit
from lakelog.conflict import Isolation
from lakelog.errors import Conflict
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import Sleeps
from tests.chaos.harness import BUCKETS, ROOT, SCHEMA, batch
from tests.chaos.oracle import Op, observe, verify

pytestmark = pytest.mark.timeout(600)

isolations = st.sampled_from(["write_serializable", "serializable"])


def bucket_sets(most: int) -> st.SearchStrategy[tuple[int, ...]]:
    return st.sets(st.integers(0, BUCKETS - 1), min_size=1, max_size=most).map(lambda b: tuple(sorted(b)))


buckets = bucket_sets(2)
our_op = st.one_of(
    st.tuples(st.just("append")),
    st.tuples(st.just("txn_append")),
    st.tuples(st.just("delete"), buckets, isolations),
)
rival_op = st.one_of(
    st.tuples(st.just("append")),
    st.tuples(st.just("txn_append"), st.sampled_from(["us", "them"]), st.integers(0, 6)),
    st.tuples(st.just("delete"), bucket_sets(BUCKETS), isolations),
    st.tuples(st.just("evolve")),
)


class RivalStore(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.before_claims: list[list[Callable[[], None]]] = []
        self.busy = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if "/_log/" in key and self.before_claims and not self.busy:
            self.busy = True
            try:
                for rival in self.before_claims.pop(0):
                    rival()
            finally:
                self.busy = False
        super().put_if_absent(key, data)


@settings(max_examples=200, deadline=None)
# A rival delete of every bucket removes our file whole and adds no rewrite, so ConcurrentAppend cannot
# mask a missed delete-delete: only R3 and re-validation stop our stale Remove.
@example(
    ours=[("append",), ("delete", (0,), "write_serializable")],
    rivals=[[], [("delete", tuple(range(BUCKETS)), "write_serializable")]],
)
@given(
    ours=st.lists(our_op, min_size=1, max_size=6), rivals=st.lists(st.lists(rival_op, max_size=2), max_size=8)
)
def test_commit_against_injected_rivals_keeps_every_invariant(
    ours: list[tuple[object, ...]], rivals: list[list[tuple[object, ...]]]
) -> None:
    store = RivalStore()
    retry = RetryPolicy(rng=lambda: 0.0, sleep=Sleeps())
    Table.create(store, ROOT, SCHEMA)
    us, them = Table.open(store, ROOT, retry=retry), Table.open(store, ROOT, retry=retry)
    journal: list[Op] = []
    counter = iter(range(10**6))

    def rival_call(op: tuple[object, ...]) -> Callable[[], None]:
        def run() -> None:
            journal.append(perform(them, "rival", next(counter), op))

        return run

    store.before_claims = [[rival_call(op) for op in claim] for claim in rivals]
    for n, op in enumerate(ours):
        journal.append(perform(us, "us", next(counter), op, txn_version=n))
    verify(observe(store, ROOT), journal)


def perform(table: Table, writer: str, n: int, op: tuple[object, ...], txn_version: int = 0) -> Op:
    kind = op[0]
    if kind == "evolve":
        snap = table.snapshot()
        evolve = Transaction(read=snap, actions=(snap.metadata,), operation="evolve")
        return Op(writer, "evolve", "acked", commit(table.store, ROOT, evolve, table.clock))
    if kind == "delete":
        chosen, isolation = op[1], op[2]
        assert isinstance(chosen, tuple) and isolation in ("write_serializable", "serializable")
        level: Isolation = "serializable" if isolation == "serializable" else "write_serializable"
        try:
            version = table.delete_where(pc.field("bucket").isin(chosen), isolation=level)
        except Conflict:
            return Op(writer, "delete", "conflict", buckets=chosen, isolation=level)
        return Op(
            writer,
            "delete",
            "nothing" if version is None else "acked",
            version,
            buckets=chosen,
            isolation=level,
        )
    data = batch(writer, n)
    rows = tuple(data.column("id").to_pylist())
    txn = None
    if kind == "txn_append":
        app, number = (op[1], op[2]) if len(op) == 3 else ("us", txn_version)
        assert isinstance(app, str) and isinstance(number, int)
        txn = Txn(app, number)
    try:
        appended = table.append(data) if txn is None else table.append(data, txn=txn)
    except Conflict:
        return Op(writer, "append", "conflict", rows=rows)
    return Op(writer, "append", "skipped" if appended is None else "acked", appended, rows)
