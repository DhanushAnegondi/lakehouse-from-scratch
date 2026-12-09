from __future__ import annotations

import os
import random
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
    if any(part in ("", ".", "..") for part in key.split("/")):
        raise ValueError(f"key {key!r} must be relative with no empty, '.' or '..' segment")
    return key


def checked_prefix(prefix: str) -> str:
    if directory := prefix.rpartition("/")[0]:
        checked(directory)
    return prefix


class MemoryStore:
    def __init__(self) -> None:
        self._objects: dict[str, tuple[bytes, int]] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> bytes:
        with self._lock:
            try:
                return self._objects[checked(key)][0]
            except KeyError:
                raise NotFound(key) from None

    def put(self, key: str, data: bytes) -> None:
        with self._lock:
            self._objects[checked(key)] = (data, time.time_ns() // 1_000_000)

    def put_if_absent(self, key: str, data: bytes) -> None:
        with self._lock:
            if checked(key) in self._objects:
                raise VersionExists(key)
            self._objects[key] = (data, time.time_ns() // 1_000_000)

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


class LocalStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def get(self, key: str) -> bytes:
        try:
            return (self.root / checked(key)).read_bytes()
        except FileNotFoundError:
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
        keys = sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())
        return [
            ObjectInfo(key, (self.root / key).stat().st_mtime_ns // 1_000_000)
            for key in keys
            if key.startswith(prefix) and not key.startswith(f"{TMP}/")
        ]

    def delete(self, key: str) -> None:
        (self.root / checked(key)).unlink(missing_ok=True)

    def _write(self, key: str, data: bytes, publish: Callable[[Path, Path], None]) -> None:
        final = self.root / checked(key)
        final.parent.mkdir(parents=True, exist_ok=True)
        temp = self.root / TMP / uuid.uuid4().hex
        temp.parent.mkdir(parents=True, exist_ok=True)
        try:
            with temp.open("wb") as f:
                f.write(data)
                os.fsync(f.fileno())
            publish(temp, final)
            directory = os.open(final.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temp.unlink(missing_ok=True)


class S3Store:
    def __init__(self, client: S3Client, bucket: str, prefix: str) -> None:
        self.client = client
        self.bucket = bucket
        self.prefix = prefix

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
                status = e.response["ResponseMetadata"]["HTTPStatusCode"]
                if status == 412:
                    raise VersionExists(key) from e
                if status != 409 or attempt == S3_CONFLICT_RETRIES:
                    raise
                time.sleep(random.uniform(0, 0.05 * 2**attempt))

    def list(self, prefix: str) -> list[ObjectInfo]:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=f"{self.prefix}/{checked_prefix(prefix)}"
        )
        return [
            ObjectInfo(o["Key"].removeprefix(f"{self.prefix}/"), int(o["LastModified"].timestamp() * 1000))
            for page in pages
            for o in page.get("Contents", [])
        ]

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self._key(key))

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{checked(key)}"
