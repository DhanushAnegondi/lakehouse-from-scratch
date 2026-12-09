import uuid
from dataclasses import dataclass

from lakelog.actions import Action, Add, Clock, Commit, CommitInfo, Remove, Version
from lakelog.errors import UnsupportedProtocol, VersionExists
from lakelog.log import read_commit, write_commit
from lakelog.replay import Snapshot
from lakelog.store import ObjectStore


@dataclass(frozen=True, slots=True)
class Transaction:
    read: Snapshot | None
    actions: tuple[Action, ...]
    operation: str


def check_writable(read: Snapshot) -> None:
    if read.protocol.min_writer_version > 1:
        raise UnsupportedProtocol(
            f"table needs writer version {read.protocol.min_writer_version}; lakelog writes 1"
        )


def commit(store: ObjectStore, root: str, txn: Transaction, clock: Clock) -> Version:
    read = txn.read
    if read is not None:
        check_writable(read)
    live = {} if read is None else read.files
    for action in txn.actions:
        if isinstance(action, Remove) and action.path not in live:
            raise ValueError(f"cannot remove {action.path!r}: it is not a live file")
        if isinstance(action, Add) and action.path in live:
            raise ValueError(f"cannot add {action.path!r}: it is already a live file")
    version = Version(0 if read is None else read.version + 1)
    now = clock() if read is None else max(clock(), read.timestamp_ms + 1)
    staged = Commit(CommitInfo(now, txn.operation, uuid.uuid4().hex), txn.actions)
    try:
        write_commit(store, root, version, staged)
    except VersionExists:
        if read_commit(store, root, version).info.commit_id != staged.info.commit_id:
            raise
    return version
