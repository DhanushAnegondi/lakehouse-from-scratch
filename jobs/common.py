import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

import boto3

from lakelog.store import LocalStore, ObjectStore, S3Store


def store_at(uri: str) -> tuple[ObjectStore, str]:
    if uri.startswith("s3://"):
        bucket, _, key = uri.removeprefix("s3://").rstrip("/").partition("/")
        prefix, _, name = key.rpartition("/")
        if not bucket or not name:
            raise ValueError(f"{uri!r}: use s3://bucket/[prefix/]table")
        client = boto3.client("s3", endpoint_url=os.environ.get("LAKELOG_S3_ENDPOINT"))
        return S3Store(client, bucket, prefix), name
    path = Path(uri)
    return LocalStore(path.parent), path.name


class JsonLines(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        line: dict[str, Any] = {
            "ts": round(record.created, 3),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
            **getattr(record, "lakelog", {}),
        }
        if record.exc_info:
            line["exc"] = logging.Formatter().formatException(record.exc_info)
        print(json.dumps(line, default=str), file=sys.stderr, flush=True)


def setup_logging() -> None:
    root = logging.getLogger()
    if not any(isinstance(h, JsonLines) for h in root.handlers):
        root.addHandler(JsonLines())
    if root.getEffectiveLevel() > logging.INFO:
        root.setLevel(logging.INFO)
