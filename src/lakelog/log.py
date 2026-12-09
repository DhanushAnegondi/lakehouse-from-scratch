import re
import uuid
from collections.abc import Iterable, Iterator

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


def read_commits(
    store: ObjectStore, root: str, versions: Iterable[Version]
) -> Iterator[tuple[Version, Commit]]:
    return ((v, read_commit(store, root, v)) for v in versions)


def load_snapshot(store: ObjectStore, root: str, version: Version | None = None) -> Snapshot:
    found = list_versions(store, root)
    if not found:
        raise NotFound(f"no commits under {root}/_log/")
    target = found[-1] if version is None else version
    if not 0 <= target <= found[-1]:
        raise NotFound(f"version {target} is outside 0..{found[-1]}")
    if target not in found:
        raise CorruptTable(f"version {target} is missing from {root}/_log/")
    return replay(read_commits(store, root, (v for v in found if v <= target)))


def write_commit(store: ObjectStore, root: str, version: Version, commit: Commit) -> None:
    store.put_if_absent(commit_key(root, version), encode_commit(commit))
