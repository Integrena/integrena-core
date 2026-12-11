"""SRP unit tests for cloud-agnostic ObstoreObjectStorage.from_cell_config dispatch."""

from __future__ import annotations

from pathlib import Path

import pytest

from connectors.storage import ObstoreObjectStorage
from connectors.storage.obstore_adapter import extract_aws_s3_region


@pytest.mark.parametrize(
    ("endpoint", "expected"),
    [
        ("https://s3.us-east-1.amazonaws.com", "us-east-1"),
        ("https://s3-fips.us-gov-west-1.amazonaws.com", "us-gov-west-1"),
        ("https://s3.dualstack.eu-central-1.amazonaws.com", "eu-central-1"),
        ("https://rustfs.integrena-platform.svc.cluster.local:9000", None),
    ],
)
def test_extract_aws_s3_region_parses_regional_endpoints(
    endpoint: str,
    expected: str | None,
) -> None:
    assert extract_aws_s3_region(endpoint) == expected


def test_from_cell_config_supports_memory_endpoint() -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint="memory://test-cell",
        bucket="ignored-for-memory",
    )
    assert store.base_uri == "memory://test-cell"


def test_from_cell_config_supports_file_endpoint(tmp_path: Path) -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint=f"file://{tmp_path}",
        bucket="ignored-for-file",
    )
    assert store.base_uri == f"file://{tmp_path.resolve()}"


def test_from_cell_config_builds_s3_store() -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint="https://s3.us-east-1.amazonaws.com",
        bucket="integrena-acme-prod-data",
        access_key="AKIAEXAMPLE",
        secret_key="secret-example",
        allow_http=False,
    )
    assert store.base_uri == "s3://integrena-acme-prod-data"


def test_from_cell_config_builds_s3_store_with_explicit_region() -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint="",
        bucket="integrena-acme-prod-data",
        region="us-east-1",
    )
    assert store.base_uri == "s3://integrena-acme-prod-data"


def test_from_cell_config_builds_azblob_store_from_blob_endpoint() -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="azblob",
        endpoint="https://igacmeproddata.blob.core.windows.net",
        bucket="integrena-data",
        allow_http=False,
    )
    assert store.base_uri == "az://integrena-data"


def test_from_cell_config_builds_gcs_store() -> None:
    store = ObstoreObjectStorage.from_cell_config(
        scheme="gcs",
        endpoint="https://storage.googleapis.com",
        bucket="integrena-acme-prod-gcs",
        allow_http=False,
    )
    assert store.base_uri == "gs://integrena-acme-prod-gcs"


def test_from_cell_config_rejects_empty_bucket() -> None:
    with pytest.raises(ValueError, match="bucket"):
        ObstoreObjectStorage.from_cell_config(
            scheme="s3",
            endpoint="https://s3.us-east-1.amazonaws.com",
            bucket="   ",
        )


def test_from_cell_config_rejects_unsupported_scheme() -> None:
    with pytest.raises(ValueError, match="Unsupported object store scheme"):
        ObstoreObjectStorage.from_cell_config(
            scheme="hdfs",
            endpoint="https://example.internal",
            bucket="data",
        )
