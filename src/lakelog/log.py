import re
import uuid
from collections.abc import Iterator

from lakelog.actions import Commit, Version, decode_commit, encode_commit
from lakelog.errors import CorruptTable, NotFound
from lakelog.replay import Snapshot, replay
from lakelog.store import ObjectStore

COMMIT_NAME = re.compile(r"[0-9]{20}\.json")


def commit_key(root: str, version: int) -> str:
    return f"{root}/_log/{version:020d}.json"


def data_key(root: str, path: str) -> str:
    return f"{root}/{path}"


def new_data_path() -> str:
    return f"data/{uuid.uuid4().hex}.parquet"


def list_versions(store: ObjectStore, root: str) -> list[Version]:
    prefix = f"{root}/_log/"
    names = (o.key.removeprefix(prefix) for o in store.list(prefix))
    return [Version(int(name[:20])) for name in names if COMMIT_NAME.fullmatch(name)]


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


def load_snapshot(store: ObjectStore, root: str, version: Version | None = None) -> Snapshot:
    top = latest_listed(store, root)
    target = top if version is None else version
    if not 0 <= target <= top:
        raise NotFound(f"version {target} is outside 0..{top}")
    return replay(read_commits(store, root, target))


def catch_up(
    store: ObjectStore, root: str, base: Snapshot, first: Commit | None = None, *, limit: int = 1000
) -> tuple[Snapshot, list[tuple[Version, Commit]]]:
    winners = [] if first is None else [(Version(base.version + 1), first)]
    while len(winners) < limit:
        version = Version(base.version + 1 + len(winners))
        try:
            winners.append((version, read_commit(store, root, version)))
        except NotFound:
            break
    return replay(winners, base), winners


def write_commit(store: ObjectStore, root: str, version: Version, commit: Commit) -> None:
    data = encode_commit(commit)
    try:
        decode_commit(data)
    except CorruptTable as e:
        raise ValueError(f"v{version}: refusing a commit no reader can decode: {e}") from e
    store.put_if_absent(commit_key(root, version), data)
