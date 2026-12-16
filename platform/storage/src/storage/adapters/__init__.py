"""Cloud-agnostic object storage adapters (obstore S3/GCS/ADLS/Local + POSIX filesystem)."""

from storage.adapters.filesystem import FileSystemObjectStorage
from storage.adapters.obstore_adapter import ObstoreObjectStorage, extract_aws_s3_region

__all__ = [
    "FileSystemObjectStorage",
    "ObstoreObjectStorage",
    "extract_aws_s3_region",
]
