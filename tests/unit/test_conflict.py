from collections.abc import Callable, Sequence

import pytest

from lakelog.actions import Action, Add, Commit, Protocol, Remove, Txn, Version
from lakelog.conflict import Isolation, Predicate, Transaction, check
from lakelog.errors import Conflict, LakelogError
from lakelog.log import load_snapshot
from lakelog.replay import Snapshot
from lakelog.store import MemoryStore
from tests.builders import EVOLVED, A, B, C, D, E, Z, at_v1_with_a_and_b, commit

A2, A3 = "data/a2", "data/a3"
BOTH: tuple[Isolation, ...] = ("write_serializable", "serializable")
WS: tuple[Isolation, ...] = ("write_serializable",)
S: tuple[Isolation, ...] = ("serializable",)
Verdict = tuple[str, int | None, str | None] | None


def everything(_: Add) -> bool:
    return True


def nothing(_: Add) -> bool:
    return False


def read_at_v1() -> Snapshot:
    store = MemoryStore()
    at_v1_with_a_and_b(store)
    return load_snapshot(store, "t")


READ = read_at_v1()


def loser(
    actions: tuple[Action, ...],
    isolation: Isolation,
    read_files: frozenset[str] = frozenset(),
    read_predicate: Predicate | None = None,
) -> Transaction:
    return Transaction(
        read=READ,
        actions=actions,
        operation="test",
        read_files=read_files,
        read_predicate=read_predicate,
        isolation=isolation,
    )


def winners(*commits: Sequence[Action]) -> list[tuple[Version, Commit]]:
    return [(Version(2 + i), commit(1002 + i, *actions)) for i, actions in enumerate(commits)]


def verdict(found: Conflict | None) -> Verdict:
    return None if found is None else (found.kind, found.version, found.path)


def delete_shape(isolation: Isolation) -> Transaction:
    return loser((Remove(A), Add(A2, 1)), isolation, frozenset({A, B}), everything)


ROWS: dict[str, tuple[tuple[Action, ...], frozenset[str], Predicate | None]] = {
    "R1-blind-append": ((Add(C, 1),), frozenset(), None),
    "R2-append-with-txn": ((Add(C, 1), Txn("j", 5)), frozenset(), None),
    "R3-removes-files-it-read": ((Remove(A), Add(A2, 1)), frozenset({A, B}), None),
    "R4-reads-with-a-predicate": ((Add(C, 1),), frozenset({A, B}), everything),
    "R5-metadata-change": ((EVOLVED,), frozenset(), None),
    "R6-protocol-change": ((Protocol(1, 1),), frozenset(), None),
}

COLUMNS: dict[str, list[tuple[Action, ...]]] = {
    "winner-blind-add": [(Add(D, 1),)],
    "winner-add-in-a-rewrite": [(Add(Z, 1),), (Remove(Z), Add(D, 1))],
    "winner-compaction-add": [(Add(Z, 1),), (Remove(Z, data_change=False), Add(D, 1, data_change=False))],
    "winner-removes-a": [(Remove(A),)],
    "winner-removes-b": [(Remove(B),)],
    "winner-metadata": [(EVOLVED,)],
    "winner-protocol": [(Protocol(1, 1),)],
    "winner-txn-same-app": [(Txn("j", 7),)],
    "winner-txn-other-app": [(Txn("k", 9),)],
}

MC, PC, CT = ("MetadataChanged", 2, None), ("ProtocolChanged", 2, None), ("ConcurrentTransaction", 2, None)
NO_DATA_CONFLICT: dict[str, tuple[Verdict, Verdict]] = {
    "winner-blind-add": (None, None),
    "winner-add-in-a-rewrite": (None, None),
    "winner-compaction-add": (None, None),
    "winner-removes-a": (None, None),
    "winner-removes-b": (None, None),
    "winner-metadata": (MC, MC),
    "winner-protocol": (PC, PC),
    "winner-txn-same-app": (CT, CT),
    "winner-txn-other-app": (None, None),
}
MATRIX: dict[str, dict[str, tuple[Verdict, Verdict]]] = {
    "R1-blind-append": {k: v for k, v in NO_DATA_CONFLICT.items() if k != "winner-txn-same-app"},
    "R2-append-with-txn": NO_DATA_CONFLICT,
    "R3-removes-files-it-read": NO_DATA_CONFLICT
    | {
        "winner-removes-a": (("ConcurrentDeleteDelete", 2, A), ("ConcurrentDeleteDelete", 2, A)),
        "winner-removes-b": (("ConcurrentDeleteRead", 2, B), ("ConcurrentDeleteRead", 2, B)),
    },
    "R4-reads-with-a-predicate": NO_DATA_CONFLICT
    | {
        "winner-blind-add": (None, ("ConcurrentAppend", 2, D)),
        "winner-add-in-a-rewrite": (("ConcurrentAppend", 3, D), ("ConcurrentAppend", 2, Z)),
        "winner-compaction-add": (None, ("ConcurrentAppend", 2, Z)),
        "winner-removes-a": (("ConcurrentDeleteRead", 2, A), ("ConcurrentDeleteRead", 2, A)),
        "winner-removes-b": (("ConcurrentDeleteRead", 2, B), ("ConcurrentDeleteRead", 2, B)),
    },
    "R5-metadata-change": NO_DATA_CONFLICT,
    "R6-protocol-change": NO_DATA_CONFLICT,
}

CELLS = [
    pytest.param(row, column, isolation, cell[i], id=f"{row}|{column}|{isolation}")
    for row, columns in MATRIX.items()
    for column, cell in columns.items()
    for i, isolation in enumerate(BOTH)
]


@pytest.mark.parametrize(("row", "column", "isolation", "expected"), CELLS)
def test_conflict_matrix_cell(row: str, column: str, isolation: Isolation, expected: Verdict) -> None:
    actions, read_files, predicate = ROWS[row]
    if column == "winner-txn-same-app" and not any(isinstance(a, Txn) for a in actions):
        actions = (*actions, Txn("j", 5))
    txn = loser(actions, isolation, read_files, predicate)
    assert verdict(check(txn, winners(*COLUMNS[column]))) == expected


def test_the_matrix_has_one_case_per_cell_and_isolation_level() -> None:
    assert len(CELLS) == 2 * (6 * 9 - 1)


DESIGN_CASES = [
    pytest.param(lambda i: loser((Add(C, 1),), i), [(Add(D, 1),)], BOTH, None, id="1-append-vs-append"),
    pytest.param(
        lambda i: loser((Add(C, 1),), i),
        [(Add(D, 1),), (Protocol(1, 1),)],
        BOTH,
        ("ProtocolChanged", 3, None),
        id="2-append-vs-later-protocol",
    ),
    pytest.param(
        lambda i: loser((Add(C, 1),), i), [(EVOLVED,)], BOTH, ("MetadataChanged", 2, None), id="3-metadata"
    ),
    pytest.param(
        delete_shape, [(Remove(A), Add(A3, 1))], BOTH, ("ConcurrentDeleteDelete", 2, A), id="4-delete-delete"
    ),
    pytest.param(delete_shape, [(Remove(B),)], BOTH, ("ConcurrentDeleteRead", 2, B), id="5-delete-read"),
    pytest.param(
        delete_shape,
        [(Remove(B),), (Add(D, 1),)],
        BOTH,
        ("ConcurrentDeleteRead", 2, B),
        id="5-delete-read-then-blind-append",
    ),
    pytest.param(delete_shape, [(Add(D, 1),)], WS, None, id="6-ws-delete-vs-blind-append"),
    pytest.param(
        delete_shape, [(Add(D, 1),)], S, ("ConcurrentAppend", 2, D), id="7-s-delete-vs-blind-append"
    ),
    pytest.param(
        delete_shape,
        [(Add(D, 1),), (Remove(D), Add(E, 1))],
        WS,
        ("ConcurrentAppend", 3, E),
        id="8-ws-delete-vs-a-rewrite-after-a-blind-append",
    ),
    pytest.param(
        delete_shape,
        [(Add(D, 1),), (Remove(D), Add(E, 1))],
        S,
        ("ConcurrentAppend", 2, D),
        id="8-s-first-hit-is-the-blind-append",
    ),
    pytest.param(
        delete_shape,
        [(Add(Z, 1),), (Remove(Z), Add(E, 1)), (Add(D, 1),)],
        WS,
        ("ConcurrentAppend", 3, E),
        id="8-ws-rewrite-is-not-the-last-winner",
    ),
    pytest.param(
        delete_shape,
        [(Add(D, 1),), (Remove(D, data_change=False), Add(E, 1, data_change=False))],
        WS,
        None,
        id="9-ws-compaction-adds-are-not-new-data",
    ),
    pytest.param(
        delete_shape,
        [(Add(D, 1),), (Remove(D, data_change=False), Add(E, 1, data_change=False))],
        S,
        ("ConcurrentAppend", 2, D),
        id="9-s-blind-append-still-conflicts",
    ),
    pytest.param(
        delete_shape,
        [(EVOLVED, Remove(A))],
        BOTH,
        ("MetadataChanged", 2, None),
        id="10-metadata-before-removes",
    ),
]


@pytest.mark.parametrize(("make", "commits", "levels", "expected"), DESIGN_CASES)
def test_design_case(
    make: Callable[[Isolation], Transaction],
    commits: list[tuple[Action, ...]],
    levels: tuple[Isolation, ...],
    expected: Verdict,
) -> None:
    for isolation in levels:
        assert verdict(check(make(isolation), winners(*commits))) == expected, isolation


ORDER_CASES = [
    pytest.param(
        loser((Add(C, 1),), "write_serializable"),
        [(Protocol(1, 1), EVOLVED)],
        ("ProtocolChanged", 2, None),
        id="protocol-before-metadata",
    ),
    pytest.param(
        loser((Add(C, 1), Txn("j", 5)), "write_serializable"),
        [(EVOLVED, Txn("j", 7))],
        ("MetadataChanged", 2, None),
        id="metadata-before-txn",
    ),
    pytest.param(
        loser((Remove(A), Add(A2, 1), Txn("j", 5)), "write_serializable", frozenset({A, B})),
        [(Txn("j", 7), Remove(A))],
        ("ConcurrentTransaction", 2, None),
        id="txn-before-removes",
    ),
    pytest.param(
        loser((Remove(B), Add(A2, 1)), "write_serializable", frozenset({A, B})),
        [(Remove(A), Remove(B))],
        ("ConcurrentDeleteDelete", 2, B),
        id="delete-delete-before-delete-read",
    ),
    pytest.param(
        loser((Add(C, 1),), "write_serializable", frozenset({A, B}), everything),
        [(Remove(B), Remove(A))],
        ("ConcurrentDeleteRead", 2, A),
        id="removed-paths-in-sorted-order",
    ),
    pytest.param(
        loser((Add(C, 1),), "serializable", frozenset({A, B}), everything),
        [(Add(E, 1), Add(D, 1))],
        ("ConcurrentAppend", 2, D),
        id="added-paths-in-sorted-order",
    ),
    pytest.param(
        loser((Add(C, 1),), "serializable", frozenset({A, B}), everything),
        [(Remove(B), Add(D, 1))],
        ("ConcurrentDeleteRead", 2, B),
        id="removes-before-adds",
    ),
    pytest.param(
        loser((Remove(A), Add(A2, 1)), "write_serializable", frozenset({A, B})),
        [(Remove(B),), (EVOLVED,)],
        ("ConcurrentDeleteRead", 2, B),
        id="winners-in-version-order",
    ),
    pytest.param(
        loser((Add(C, 1),), "write_serializable"),
        [(READ.metadata,)],
        ("MetadataChanged", 2, None),
        id="metadata-equal-to-the-current-one-still-counts",
    ),
]


@pytest.mark.parametrize(("txn", "commits", "expected"), ORDER_CASES)
def test_the_first_hit_in_check_order_is_reported(
    txn: Transaction, commits: list[tuple[Action, ...]], expected: Verdict
) -> None:
    assert verdict(check(txn, winners(*commits))) == expected


@pytest.mark.parametrize("isolation", BOTH)
def test_a_predicate_that_matches_no_added_file_never_raises_concurrent_append(isolation: Isolation) -> None:
    txn = loser((Add(C, 1),), isolation, frozenset({A, B}), nothing)
    assert check(txn, winners((Add(Z, 1),), (Remove(Z), Add(D, 1)))) is None


def test_the_predicate_sees_each_added_file_so_only_matching_ones_conflict() -> None:
    def only_e(add: Add) -> bool:
        return add.path == E

    txn = loser((Add(C, 1),), "serializable", frozenset({A, B}), only_e)
    assert verdict(check(txn, winners((Add(D, 1),), (Add(E, 1),)))) == ("ConcurrentAppend", 3, E)


def test_a_transaction_that_names_no_isolation_is_write_serializable() -> None:
    reader = Transaction(READ, (Add(C, 1),), "test", frozenset({A, B}), everything)
    assert check(reader, winners((Add(D, 1),))) is None


@pytest.mark.parametrize("isolation", BOTH)
def test_no_winners_is_no_conflict(isolation: Isolation) -> None:
    assert check(delete_shape(isolation), []) is None


def test_check_is_pure_and_returns_the_same_conflict_twice() -> None:
    txn, found = delete_shape("serializable"), winners((Add(D, 1),))
    assert verdict(check(txn, found)) == verdict(check(txn, found)) == ("ConcurrentAppend", 2, D)


def test_conflict_is_a_lakelog_error_carrying_kind_version_and_path() -> None:
    found = check(delete_shape("write_serializable"), winners((Remove(A), Add(A3, 1))))
    assert isinstance(found, Conflict)
    assert isinstance(found, LakelogError)
    assert (found.kind, found.version, found.path) == ("ConcurrentDeleteDelete", 2, A)
