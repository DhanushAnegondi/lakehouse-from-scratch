import pytest

from jobs.common import store_at
from lakelog.store import S3Store


@pytest.fixture(autouse=True)
def offline_region(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")


@pytest.mark.parametrize("uri", ["s3://b/p/t", "s3://b/p/t/"])
def test_store_at_splits_an_s3_uri_into_bucket_prefix_and_table(uri: str) -> None:
    store, name = store_at(uri)
    assert isinstance(store, S3Store)
    assert (store.bucket, store.prefix, name) == ("b", "p/", "t")


@pytest.mark.parametrize("uri", ["s3://b", "s3://b/", "s3:///t", "s3://"])
def test_store_at_refuses_an_s3_uri_without_a_bucket_or_table(uri: str) -> None:
    with pytest.raises(ValueError):
        store_at(uri)
