import json
import logging
import re
import time
import uuid
from collections.abc import Iterator

from lakelog.actions import Commit, Version, decode_commit, encode_commit
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.errors import CorruptTable, NotFound, UnsupportedProtocol
from lakelog.replay import Snapshot, replay
from lakelog.store import ObjectStore

COMMIT_NAME = re.compile(r"[0-9]{20}\.json")
CHECKPOINT_NAME = re.compile(r"[0-9]{20}\.checkpoint\.parquet")
POINTER = "_last_checkpoint"
STALE = 100
CUT = 1000
checkpoint_log = logging.getLogger("lakelog.checkpoint")


def commit_key(root: str, version: int) -> str:
    return f"{root}/_log/{version:020d}.json"


def checkpoint_key(root: str, version: int) -> str:
    return f"{root}/_log/{version:020d}.checkpoint.parquet"


def pointer_key(root: str) -> str:
    return f"{root}/_log/{POINTER}"


def warn(root: str, version: int | None, outcome: str, reason: str) -> None:
    record = dict(table=root, version=version, outcome=outcome, reason=reason)
    checkpoint_log.warning("checkpoint %s: %s", outcome, reason, extra={"lakelog": record})


def data_key(root: str, path: str) -> str:
    return f"{root}/{path}"


def new_data_path() -> str:
    return f"data/{uuid.uuid4().hex}.parquet"


def list_versions(store: ObjectStore, root: str) -> list[Version]:
    return _listing(store, root)[0]


def read_commit(store: ObjectStore, root: str, version: Version) -> Commit:
    return decode_commit(store.get(commit_key(root, version)))


def read_commits(store: ObjectStore, root: str, top: Version) -> Iterator[tuple[Version, Commit]]:
    for version in map(Version, range(top + 1)):
        try:
            yield version, read_commit(store, root, version)
        except NotFound:
            raise CorruptTable(f"version {version} is missing from {root}/_log/ below {top}") from None


def latest_listed(store: ObjectStore, root: str) -> Version:
    found = list_versions(store, root)
    if not found:
        raise NotFound(f"no commits under {root}/_log/")
    return max(found)


def write_checkpoint(store: ObjectStore, root: str, snap: Snapshot, commit_id: str) -> None:
    started = time.monotonic()
    data = encode_checkpoint(snap, commit_id)
    store.put(checkpoint_key(root, snap.version), data)
    store.put(pointer_key(root), json.dumps({"version": snap.version}, separators=(",", ":")).encode())
    record = dict(table=root, version=snap.version, outcome="written", bytes=len(data), files=len(snap.files))
    record["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
    checkpoint_log.info("checkpoint written", extra={"lakelog": record})


def read_checkpoint(store: ObjectStore, root: str, version: Version) -> Snapshot | None:
    try:
        snap, commit_id = decode_checkpoint(store.get(checkpoint_key(root, version)))
        info = read_commit(store, root, version).info
        if (snap.version, snap.timestamp_ms, commit_id) != (version, info.timestamp_ms, info.commit_id):
            raise CorruptTable(
                f"header {snap.version} {snap.timestamp_ms} {commit_id!r} is not commit {version}"
            )
        return snap
    except (CorruptTable, NotFound, UnsupportedProtocol) as e:
        warn(root, version, "invalid", f"{checkpoint_key(root, version)}: {e!r}")
        return None


def version_at(store: ObjectStore, root: str, as_of: int, latest: Snapshot) -> Version:
    if as_of > latest.timestamp_ms:
        raise NotFound(f"{as_of} is after the latest commit at {latest.timestamp_ms}; use snapshot()")
    if as_of == latest.timestamp_ms:
        return latest.version

    def stamp(version: int) -> int:
        try:
            return read_commit(store, root, Version(version)).info.timestamp_ms
        except NotFound:
            raise CorruptTable(f"version {version} is missing below {latest.version}") from None

    if latest.version == 0 or as_of < stamp(0):
        raise NotFound(f"table did not exist at {as_of}")
    lo, hi = 0, int(latest.version)  # stamps strictly increase: ts(lo) <= as_of < ts(hi)
    while hi - lo > 1:
        mid = (lo + hi) // 2
        lo, hi = (mid, hi) if stamp(mid) <= as_of else (lo, mid)
    return Version(lo)


def load_snapshot(store: ObjectStore, root: str, version: Version | None = None) -> Snapshot:
    return _latest(store, root) if version is None else _pinned(store, root, version)


def _listing(store: ObjectStore, root: str) -> tuple[list[Version], list[Version]]:
    prefix = f"{root}/_log/"
    names = [o.key.removeprefix(prefix) for o in store.list(prefix)]
    commits = [Version(int(n[:20])) for n in names if COMMIT_NAME.fullmatch(n)]
    return commits, [Version(int(n[:20])) for n in names if CHECKPOINT_NAME.fullmatch(n)]


def _anchor(
    store: ObjectStore, root: str, checkpoints: list[Version], target: int, floor: Snapshot | None
) -> Snapshot | None:
    above = -1 if floor is None else floor.version
    for c in sorted((c for c in checkpoints if above < c <= target), reverse=True):
        if (snap := read_checkpoint(store, root, c)) is not None:
            return snap
    return floor


def _replay_to(store: ObjectStore, root: str, base: Snapshot | None, top: int) -> Snapshot:
    start = 0 if base is None else base.version + 1
    return replay(((v, read_commit(store, root, v)) for v in map(Version, range(start, top + 1))), base)


def read_pointer(store: ObjectStore, root: str) -> Version | None:
    try:
        data = store.get(pointer_key(root))
    except NotFound:
        return None
    try:
        version = json.loads(data)["version"]
    except (KeyError, RecursionError, TypeError, ValueError):
        version = None
    if type(version) is not int or not 0 <= version < 2**63:
        warn(root, None, "invalid", f"unparsable {pointer_key(root)}: {data[:100]!r}")
        return None
    return Version(version)


def _latest(store: ObjectStore, root: str) -> Snapshot:
    pointed = read_pointer(store, root)
    floor = None if pointed is None else read_checkpoint(store, root, pointed)
    if floor is not None:
        snap, winners = catch_up(store, root, floor, limit=STALE)
        if len(winners) < STALE:
            return snap
        warn(root, pointed, "pointer_stale", f"tail from checkpoint {pointed} passed {STALE} commits")
        floor = snap
    commits, checkpoints = _listing(store, root)
    if not commits:
        raise NotFound(f"no commits under {root}/_log/")
    top = max(commits)
    try:
        base = _anchor(store, root, [c for c in checkpoints if c != pointed], top, floor)
        snap = _replay_to(store, root, base, top)
    except NotFound as e:
        raise CorruptTable(f"{e} is missing below the listed {top}") from None
    snap, winners = catch_up(store, root, snap)
    if len(winners) == CUT:
        warn(root, snap.version, "tail_cut", f"writers outran the reader; returning {snap.version} >= {top}")
    return snap


def _pinned(store: ObjectStore, root: str, version: Version) -> Snapshot:
    if not 0 <= version < 2**63:
        raise NotFound(f"version {version} is outside 0..2**63-1")
    pointed = read_pointer(store, root)
    near = pointed if pointed is not None and pointed <= version and version - pointed < STALE else None
    base = None if near is None else read_checkpoint(store, root, near)
    listing = None
    if base is None:  # far from the pointer, or its checkpoint is invalid: anchor on the newest listed one
        listing = _listing(store, root)
        base = _anchor(store, root, [c for c in listing[1] if c != near], version, None)
    try:
        return _replay_to(store, root, base, version)
    except NotFound:
        fresh = listing is None
        commits = (listing or _listing(store, root))[0]
        past = not commits or version > max(commits)
        if past and fresh:
            raise NotFound(f"version {version} is past the latest listed commit") from None
    try:  # it may have landed after our 404 or after an anchor LIST taken before it; commits are immutable
        return _replay_to(store, root, base, version)
    except NotFound:
        if past:
            raise NotFound(f"version {version} is past the latest listed commit") from None
        raise CorruptTable(f"a version below {version} is missing from {root}/_log/") from None


def catch_up(
    store: ObjectStore, root: str, base: Snapshot, first: Commit | None = None, *, limit: int = CUT
) -> tuple[Snapshot, list[tuple[Version, Commit]]]:
    winners = [] if first is None else [(Version(base.version + 1), first)]

    def read() -> Iterator[tuple[Version, Commit]]:  # lazy, so the first bad version raises, as in replay
        yield from list(winners)
        while len(winners) < limit:
            version = Version(base.version + 1 + len(winners))
            try:
                winners.append((version, read_commit(store, root, version)))
            except NotFound:
                return
            yield winners[-1]

    return replay(read(), base), winners


def write_commit(store: ObjectStore, root: str, version: Version, commit: Commit) -> None:
    data = encode_commit(commit)
    try:
        decode_commit(data)
    except CorruptTable as e:
        raise ValueError(f"v{version}: refusing a commit no reader can decode: {e}") from e
    store.put_if_absent(commit_key(root, version), data)
