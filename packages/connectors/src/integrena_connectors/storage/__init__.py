"""Cloud-agnostic object storage connectors implementing ObjectStoragePort."""

from integrena_connectors.storage.filesystem import FileSystemObjectStorage
from integrena_connectors.storage.obstore_adapter import ObstoreObjectStorage

__all__ = [
    "FileSystemObjectStorage",
    "ObstoreObjectStorage",
]
