from collections.abc import Iterator
from datetime import UTC, datetime

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import ANY, Stubber
from mypy_boto3_s3 import S3Client

from lakelog.errors import VersionExists
from lakelog.store import S3_CONFLICT_RETRIES, ObjectInfo, S3Store

KEY = "t/_log/00000000000000000000.json"


def offline_client() -> S3Client:
    return boto3.client("s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


@pytest.fixture
def stubbed() -> Iterator[tuple[S3Store, Stubber]]:
    client = offline_client()
    with Stubber(client) as stub:
        yield S3Store(client, "b", "lakelog"), stub
        stub.assert_no_pending_responses()


def conditional_put(key: str = f"lakelog/{KEY}") -> dict[str, object]:
    return {"Bucket": "b", "Key": key, "Body": ANY, "IfNoneMatch": "*"}


def test_put_if_absent_retries_a_conditional_request_conflict(stubbed: tuple[S3Store, Stubber]) -> None:
    store, stub = stubbed
    stub.add_client_error(
        "put_object", "ConditionalRequestConflict", http_status_code=409, expected_params=conditional_put()
    )
    stub.add_response("put_object", {}, conditional_put())
    store.put_if_absent(KEY, b"x")


def test_put_if_absent_raises_once_every_conflict_retry_is_used(
    stubbed: tuple[S3Store, Stubber], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, stub = stubbed
    monkeypatch.setattr("lakelog.store.time.sleep", lambda _: None)
    for _ in range(S3_CONFLICT_RETRIES + 1):
        stub.add_client_error(
            "put_object",
            "ConditionalRequestConflict",
            http_status_code=409,
            expected_params=conditional_put(),
        )
    with pytest.raises(ClientError):
        store.put_if_absent(KEY, b"x")


def test_put_if_absent_raises_any_other_409_without_retrying(stubbed: tuple[S3Store, Stubber]) -> None:
    store, stub = stubbed
    stub.add_client_error(
        "put_object", "OperationAborted", http_status_code=409, expected_params=conditional_put()
    )
    with pytest.raises(ClientError):
        store.put_if_absent(KEY, b"x")


def test_put_if_absent_maps_412_to_version_exists(stubbed: tuple[S3Store, Stubber]) -> None:
    store, stub = stubbed
    stub.add_client_error(
        "put_object", "PreconditionFailed", http_status_code=412, expected_params=conditional_put()
    )
    with pytest.raises(VersionExists):
        store.put_if_absent(KEY, b"x")


@pytest.mark.parametrize(
    ("prefix", "stored"),
    [
        ("lakelog", "lakelog/t/a"),
        ("/lakelog/", "lakelog/t/a"),
        ("a/b/", "a/b/t/a"),
        ("", "t/a"),
        ("/", "t/a"),
    ],
)
def test_the_store_prefix_is_normalised_in_every_key_sent_to_s3(prefix: str, stored: str) -> None:
    client = offline_client()
    store = S3Store(client, "b", prefix)
    when = datetime(2026, 1, 1, tzinfo=UTC)
    with Stubber(client) as stub:
        stub.add_response("put_object", {}, {"Bucket": "b", "Key": stored, "Body": ANY})
        stub.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": stored, "LastModified": when}], "IsTruncated": False},
            {"Bucket": "b", "Prefix": stored.removesuffix("/a")},
        )
        store.put("t/a", b"x")
        assert store.list("t") == [ObjectInfo("t/a", int(when.timestamp() * 1000))]
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("prefix", ["a//b", "a/../b", "."])
def test_a_store_prefix_with_an_empty_or_climbing_segment_raises_value_error(prefix: str) -> None:
    client = offline_client()
    with pytest.raises(ValueError):
        S3Store(client, "b", prefix)
