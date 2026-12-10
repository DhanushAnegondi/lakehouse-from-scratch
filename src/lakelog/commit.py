import logging
import random
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial
from typing import Any

from lakelog.actions import (
    Action,
    Add,
    Clock,
    Commit,
    CommitInfo,
    Metadata,
    Remove,
    Txn,
    Version,
    check_evolution,
)
from lakelog.conflict import Transaction as Transaction
from lakelog.conflict import check
from lakelog.errors import Conflict, CorruptTable, NotFound, UnsupportedProtocol, VersionExists
from lakelog.log import catch_up, commit_key, read_commit, write_commit
from lakelog.replay import Snapshot
from lakelog.store import ObjectStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 100
    base_ms: int = 10
    cap_ms: int = 1000
    rng: Callable[[], float] = random.random
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        if self.max_attempts < 1 or self.base_ms < 0 or self.cap_ms < 0:
            raise ValueError(f"retry needs max_attempts >= 1 and base_ms, cap_ms >= 0: {self}")

    def backoff_s(self, attempt: int) -> float:
        return self.rng() * min(self.cap_ms, self.base_ms << min(attempt - 1, 30)) / 1000


def check_writable(read: Snapshot) -> None:
    if read.protocol.min_writer_version > 2:
        raise UnsupportedProtocol(
            f"table needs writer version {read.protocol.min_writer_version}; lakelog writes 2"
        )


def committed_txn(snap: Snapshot, actions: Iterable[Action]) -> tuple[Txn, Txn] | None:
    txns = [a for a in actions if isinstance(a, Txn)]
    if len({a.app_id for a in txns}) != len(txns):
        raise ValueError(f"a commit holds one Txn per app_id: {txns}")
    found = [(a, d) for a in txns if (d := snap.txns.get(a.app_id)) and d.version >= a.version]
    if found and len(found) < len(txns):
        raise Conflict("ConcurrentTransaction", snap.version)
    return found[0] if found else None


def check_live(live: Mapping[str, Add], actions: Iterable[Action], gone: Callable[[str], Exception]) -> None:
    for action in actions:
        if isinstance(action, Remove) and action.path not in live:
            raise gone(action.path)
        if isinstance(action, Add) and action.path in live:
            raise ValueError(f"cannot add {action.path!r}: it is already a live file")


def commit(
    store: ObjectStore, root: str, txn: Transaction, clock: Clock, retry: RetryPolicy = RetryPolicy()
) -> Version | None:
    record: dict[str, Any] = dict(
        table=root,
        operation=txn.operation,
        outcome="error",
        version=None,
        read_version=None if txn.read is None else txn.read.version,
        attempts=0,
        winners_read=0,
        conflict=None,
        backoff_ms=0.0,
        txn=None,
    )
    started = time.monotonic()
    try:
        version = _commit(store, root, txn, clock, retry, record)
        record.update(outcome="committed" if version is not None else "skipped", version=version)
        return version
    except Conflict as e:
        record.update(outcome="conflict", conflict=e.kind)
        raise
    finally:
        record["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
        logger.info("commit %s", record["outcome"], extra={"lakelog": record})


def _skips(snap: Snapshot, txn: Transaction, record: dict[str, Any]) -> bool:
    found = committed_txn(snap, txn.actions)
    if found is not None:
        ours, done = found
        record["txn"] = {"app_id": ours.app_id, "version": ours.version, "committed": done.version}
    return found is not None


def _commit(
    store: ObjectStore,
    root: str,
    txn: Transaction,
    clock: Clock,
    retry: RetryPolicy,
    record: dict[str, Any],
) -> Version | None:
    read = txn.read
    if read is not None:
        check_writable(read)
        for action in txn.actions:
            if isinstance(action, Metadata):
                check_evolution(read.metadata, action)
    check_live(
        {} if read is None else read.files,
        txn.actions,
        lambda path: ValueError(f"cannot remove {path!r}: it is not a live file"),
    )
    if read is not None and _skips(read, txn, record):
        return None
    commit_id = uuid.uuid4().hex
    while True:
        version = Version(0 if read is None else read.version + 1)
        now = clock() if read is None else max(clock(), read.timestamp_ms + 1)
        info = CommitInfo(now, txn.operation, commit_id, record["read_version"])
        record["attempts"] += 1
        try:
            write_commit(store, root, version, Commit(info, txn.actions))
            return version
        except VersionExists:
            try:
                lost = read_commit(store, root, version)
            except NotFound:
                raise CorruptTable(f"{commit_key(root, version)} exists yet reads as missing") from None
            if lost.info.commit_id == commit_id:
                return version
            if read is None:
                raise
            if record["attempts"] >= retry.max_attempts:
                record["outcome"] = "exhausted"
                raise VersionExists(
                    f"{commit_key(root, version)}: lost all {retry.max_attempts} attempts"
                ) from None
        pause = retry.backoff_s(record["attempts"])
        record["backoff_ms"] += pause * 1000
        retry.sleep(pause)
        new, winners = catch_up(store, root, read, lost)
        record["winners_read"] += len(winners)
        if _skips(new, txn, record):
            return None
        conflict = check(txn, winners)
        if conflict is not None:
            raise conflict
        check_live(new.files, txn.actions, partial(Conflict, "ConcurrentDeleteDelete", new.version))
        read = new
