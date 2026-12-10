from __future__ import annotations

import contextlib
import os
import random
import stat
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from botocore.exceptions import ClientError

from lakelog.errors import NotFound, VersionExists

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

TMP = ".lakelog-tmp"
S3_CONFLICT_RETRIES = 3


@dataclass(frozen=True, slots=True)
class ObjectInfo:
    key: str
    mtime_ms: int


class ObjectStore(Protocol):
    def get(self, key: str) -> bytes: ...
    def put(self, key: str, data: bytes) -> None: ...
    def put_if_absent(self, key: str, data: bytes) -> None: ...
    def list(self, prefix: str) -> list[ObjectInfo]: ...
    def delete(self, key: str) -> None: ...


def checked(key: str) -> str:
    parts = key.split("/")
    if any(part in ("", ".", "..") for part in parts) or parts[0] == TMP or "\x00" in key:
        raise ValueError(f"key {key!r} must be relative, not under {TMP}, without NUL or '', '.', '..' parts")
    return key


def checked_prefix(prefix: str) -> str:
    if prefix:
        checked(prefix.removesuffix("/"))
    return prefix


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


class MemoryStore:
    def __init__(self, clock: Callable[[], int] = _wall_ms) -> None:
        self._objects: dict[str, tuple[bytes, int]] = {}
        self._lock = threading.Lock()
        self.clock = clock

    def get(self, key: str) -> bytes:
        with self._lock:
            try:
                return self._objects[checked(key)][0]
            except KeyError:
                raise NotFound(key) from None

    def put(self, key: str, data: bytes) -> None:
        with self._lock:
            self._objects[checked(key)] = (data, self.clock())

    def put_if_absent(self, key: str, data: bytes) -> None:
        with self._lock:
            if checked(key) in self._objects:
                raise VersionExists(key)
            self._objects[key] = (data, self.clock())

    def list(self, prefix: str) -> list[ObjectInfo]:
        checked_prefix(prefix)
        with self._lock:
            return [
                ObjectInfo(key, mtime_ms)
                for key, (_, mtime_ms) in sorted(self._objects.items())
                if key.startswith(prefix)
            ]

    def delete(self, key: str) -> None:
        with self._lock:
            self._objects.pop(checked(key), None)


def _fsync_dir(path: Path) -> None:
    directory = os.open(path, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _written_before(path: Path, before_ms: int) -> bool:
    try:
        return path.stat().st_mtime_ns // 1_000_000 < before_ms
    except FileNotFoundError:  # a live put just published it
        return False


class LocalStore:
    def __init__(self, root: Path) -> None:
        self.root = root
        created = [p for p in (root, *root.parents) if not p.exists()]
        root.mkdir(parents=True, exist_ok=True)
        for path in reversed(created):
            _fsync_dir(path.parent)

    def get(self, key: str) -> bytes:
        try:
            return (self.root / checked(key)).read_bytes()
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            raise NotFound(key) from None

    def put(self, key: str, data: bytes) -> None:
        self._write(key, data, os.replace)

    def put_if_absent(self, key: str, data: bytes) -> None:
        try:
            self._write(key, data, os.link)
        except FileExistsError:
            raise VersionExists(key) from None

    def list(self, prefix: str) -> list[ObjectInfo]:
        base = self.root / checked_prefix(prefix).rpartition("/")[0]
        keys = sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*"))
        found = (self._info(k) for k in keys if k.startswith(prefix) and not k.startswith(f"{TMP}/"))
        return [info for info in found if info is not None]

    def delete(self, key: str) -> None:
        with contextlib.suppress(FileNotFoundError, IsADirectoryError, NotADirectoryError):
            (self.root / checked(key)).unlink()

    def sweep_temp(self, before_ms: int, dry_run: bool = False) -> tuple[str, ...]:
        """Delete temp files a crashed put left behind (01-log crash table) last written before before_ms."""
        old = [p for p in (self.root / TMP).glob("*") if _written_before(p, before_ms)]
        if not dry_run:
            for path in old:
                path.unlink(missing_ok=True)
        return tuple(p.name for p in old)

    def _info(self, key: str) -> ObjectInfo | None:
        try:
            found = (self.root / key).stat()
        except FileNotFoundError:
            return None
        return ObjectInfo(key, found.st_mtime_ns // 1_000_000) if stat.S_ISREG(found.st_mode) else None

    def _write(self, key: str, data: bytes, publish: Callable[[Path, Path], None]) -> None:
        final = self.root / checked(key)
        final.parent.mkdir(parents=True, exist_ok=True)
        temp = self.root / TMP / uuid.uuid4().hex
        temp.parent.mkdir(parents=True, exist_ok=True)
        try:
            with temp.open("wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            publish(temp, final)
            parent = final.parent
            for path in (parent, *parent.parents[: len(parent.relative_to(self.root).parts)]):
                _fsync_dir(path)
        finally:
            temp.unlink(missing_ok=True)


class S3Store:
    def __init__(self, client: S3Client, bucket: str, prefix: str) -> None:
        self.client = client
        self.bucket = bucket
        root = prefix.strip("/")
        self.prefix = f"{checked(root)}/" if root else ""

    def get(self, key: str) -> bytes:
        try:
            return self.client.get_object(Bucket=self.bucket, Key=self._key(key))["Body"].read()
        except self.client.exceptions.NoSuchKey:
            raise NotFound(key) from None

    def put(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._key(key), Body=data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        for attempt in range(S3_CONFLICT_RETRIES + 1):
            try:
                self.client.put_object(Bucket=self.bucket, Key=self._key(key), Body=data, IfNoneMatch="*")
                return
            except ClientError as e:
                if e.response["ResponseMetadata"]["HTTPStatusCode"] == 412:
                    raise VersionExists(key) from e
                conflict = e.response.get("Error", {}).get("Code") == "ConditionalRequestConflict"
                if not conflict or attempt == S3_CONFLICT_RETRIES:
                    raise
                time.sleep(random.uniform(0, 0.05 * 2**attempt))

    def list(self, prefix: str) -> list[ObjectInfo]:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=self.prefix + checked_prefix(prefix)
        )
        return [
            ObjectInfo(o["Key"].removeprefix(self.prefix), int(o["LastModified"].timestamp() * 1000))
            for page in pages
            for o in page.get("Contents", [])
        ]

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self._key(key))

    def _key(self, key: str) -> str:
        return self.prefix + checked(key)
