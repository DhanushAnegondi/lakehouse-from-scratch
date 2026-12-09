from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from lakelog.actions import Add, Commit, Metadata, Protocol, Remove, Txn, Unknown, Version
from lakelog.errors import CorruptTable, UnsupportedProtocol


@dataclass(frozen=True, slots=True)
class Snapshot:
    version: Version
    timestamp_ms: int
    metadata: Metadata
    protocol: Protocol
    files: Mapping[str, Add]
    txns: Mapping[str, Txn]
    tombstones: Mapping[str, int]


def in_order(
    commits: Iterable[tuple[Version, Commit]], base: Snapshot | None = None
) -> Iterator[tuple[Version, Commit]]:
    ts = 0 if base is None else base.timestamp_ms
    for expected, (version, commit) in enumerate(commits, start=0 if base is None else base.version + 1):
        if version != expected:
            raise CorruptTable(f"expected version {expected}, found {version}")
        if version > 0 and commit.info.timestamp_ms <= ts:
            raise CorruptTable(f"version {version}: timestamp {commit.info.timestamp_ms} is not after {ts}")
        ts = commit.info.timestamp_ms
        yield version, commit


def replay(commits: Iterable[tuple[Version, Commit]], base: Snapshot | None = None) -> Snapshot:
    files: dict[str, Add] = {} if base is None else dict(base.files)
    txns: dict[str, Txn] = {} if base is None else dict(base.txns)
    tombstones: dict[str, int] = {} if base is None else dict(base.tombstones)
    metadata: Metadata | None = None if base is None else base.metadata
    protocol: Protocol | None = None if base is None else base.protocol
    version, ts = (Version(-1), 0) if base is None else (base.version, base.timestamp_ms)
    for version, commit in in_order(commits, base):
        ts = commit.info.timestamp_ms
        protocol = next((a for a in commit.actions if isinstance(a, Protocol)), protocol)
        if protocol is not None and protocol.min_reader_version > 1:
            raise UnsupportedProtocol(
                f"version {version} needs reader version {protocol.min_reader_version}; lakelog reads 1"
            )
        for action in commit.actions:
            match action:
                case Metadata():
                    metadata = action
                case Txn(app_id=app):
                    txns[app] = action
                case Add(path=path):
                    files[path] = action
                    tombstones.pop(path, None)
                case Remove(path=path) if path in files:
                    del files[path]
                    tombstones[path] = ts
                case Unknown(tag=tag):
                    raise CorruptTable(f"version {version}: unknown action {tag!r} under reader version 1")
        if metadata is None or protocol is None:
            raise CorruptTable("version 0 lacks a protocol or metadata action")
    if metadata is None or protocol is None:
        raise CorruptTable("the log is empty")
    return Snapshot(
        version,
        ts,
        metadata,
        protocol,
        MappingProxyType(files),
        MappingProxyType(txns),
        MappingProxyType(tombstones),
    )
