import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.integration

WRITERS = 16
COMMIT_KEY = "_log/00000000000000000000.json"


@pytest.fixture
def s3() -> S3Client:
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
        config=Config(max_pool_connections=WRITERS),
    )


@pytest.fixture
def bucket(s3: S3Client) -> str:
    name = f"premise-{uuid.uuid4().hex[:12]}"
    s3.create_bucket(Bucket=name)
    return name


def put_if_absent(s3: S3Client, bucket: str, key: str, body: bytes) -> bool:
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*")
    except ClientError as e:
        if e.response["ResponseMetadata"]["HTTPStatusCode"] == 412:
            return False
        raise
    return True


def read(s3: S3Client, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def test_second_put_if_absent_on_same_key_is_rejected_with_412(s3: S3Client, bucket: str) -> None:
    s3.put_object(Bucket=bucket, Key=COMMIT_KEY, Body=b"first", IfNoneMatch="*")

    with pytest.raises(ClientError) as rejected:
        s3.put_object(Bucket=bucket, Key=COMMIT_KEY, Body=b"second", IfNoneMatch="*")

    assert rejected.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert rejected.value.response["Error"]["Code"] == "PreconditionFailed"
    assert read(s3, bucket, COMMIT_KEY) == b"first"


def test_racing_writers_on_one_key_produce_exactly_one_winner(s3: S3Client, bucket: str) -> None:
    start = threading.Barrier(WRITERS)

    def attempt(writer: int) -> bool:
        start.wait()
        return put_if_absent(s3, bucket, COMMIT_KEY, f"writer-{writer}".encode())

    with ThreadPoolExecutor(WRITERS) as pool:
        won = list(pool.map(attempt, range(WRITERS)))

    assert won.count(True) == 1
    assert read(s3, bucket, COMMIT_KEY) == f"writer-{won.index(True)}".encode()
