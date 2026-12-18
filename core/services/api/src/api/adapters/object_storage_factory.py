"""Cloud-agnostic ObjectStoragePort construction helper from typed CellSettings."""

from __future__ import annotations

from config import CellSettings
from storage import ObjectStoragePort
from storage.adapters import ObstoreObjectStorage


def build_object_storage_from_settings(settings: CellSettings) -> ObjectStoragePort:
    """Build cloud-agnostic ObstoreObjectStorage strictly from CellSettings (zero vendor SDKs)."""
    return ObstoreObjectStorage.from_cell_config(
        scheme=settings.object_store_scheme.value,
        endpoint=settings.object_store_endpoint,
        bucket=settings.object_store_bucket,
        access_key=settings.object_store_access_key,
        secret_key=settings.object_store_secret_key,
        allow_http=settings.object_store_allow_http,
        region=settings.object_store_region,
    )
