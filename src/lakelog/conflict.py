from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from lakelog.actions import Action, Add, Commit, Metadata, Protocol, Remove, Txn, Version
from lakelog.errors import Conflict
from lakelog.replay import Snapshot

Isolation = Literal["write_serializable", "serializable"]
Predicate = Callable[[Add], bool]


@dataclass(frozen=True, slots=True)
class Transaction:
    read: Snapshot | None
    actions: tuple[Action, ...]
    operation: str
    read_files: frozenset[str] = frozenset()
    read_predicate: Predicate | None = None
    isolation: Isolation = "write_serializable"


def is_blind_append(commit: Commit) -> bool:
    return not any(isinstance(a, Remove | Metadata | Protocol) for a in commit.actions)


def check(txn: Transaction, winners: Sequence[tuple[Version, Commit]]) -> Conflict | None:
    apps = {a.app_id for a in txn.actions if isinstance(a, Txn)}
    removing = {a.path for a in txn.actions if isinstance(a, Remove)}
    for version, winner in winners:
        if any(isinstance(a, Protocol) for a in winner.actions):
            return Conflict("ProtocolChanged", version)
        if any(isinstance(a, Metadata) for a in winner.actions):
            return Conflict("MetadataChanged", version)
        if any(isinstance(a, Txn) and a.app_id in apps for a in winner.actions):
            return Conflict("ConcurrentTransaction", version)
        removed = sorted(a.path for a in winner.actions if isinstance(a, Remove))
        for path in removed:
            if path in removing:
                return Conflict("ConcurrentDeleteDelete", version, path)
        for path in removed:
            if path in txn.read_files:
                return Conflict("ConcurrentDeleteRead", version, path)
        # WriteSerializable orders the loser before a blind append; any other winner may depend on its adds.
        if txn.read_predicate is None or (txn.isolation == "write_serializable" and is_blind_append(winner)):
            continue
        added = (a for a in winner.actions if isinstance(a, Add) and a.data_change)
        for add in sorted(added, key=lambda a: a.path):
            if txn.read_predicate(add):
                return Conflict("ConcurrentAppend", version, add.path)
    return None
