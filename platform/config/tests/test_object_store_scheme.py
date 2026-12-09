"""SRP unit tests for CellSettings.object_store_scheme parsing."""

from __future__ import annotations

import pytest

from config import CellSettings, ObjectStoreScheme


def test_cell_settings_defaults_object_store_scheme_to_s3() -> None:
    settings = CellSettings.from_env({"INTEGRENA_ENV": "local"})
    assert settings.object_store_scheme is ObjectStoreScheme.S3


@pytest.mark.parametrize(
    ("raw_scheme", "expected"),
    [
        ("s3", ObjectStoreScheme.S3),
        ("S3", ObjectStoreScheme.S3),
        ("azblob", ObjectStoreScheme.AZBLOB),
        ("AZBLOB", ObjectStoreScheme.AZBLOB),
        ("gcs", ObjectStoreScheme.GCS),
        ("GCS", ObjectStoreScheme.GCS),
    ],
)
def test_cell_settings_parses_supported_object_store_schemes(
    raw_scheme: str,
    expected: ObjectStoreScheme,
) -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_OBJECT_STORE_SCHEME": raw_scheme,
        }
    )
    assert settings.object_store_scheme is expected


def test_cell_settings_rejects_unknown_object_store_scheme() -> None:
    with pytest.raises(ValueError, match="Unsupported INTEGRENA_OBJECT_STORE_SCHEME"):
        CellSettings.from_env(
            {
                "INTEGRENA_ENV": "local",
                "INTEGRENA_OBJECT_STORE_SCHEME": "ftp",
            }
        )
