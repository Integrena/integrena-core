"""Platform infrastructure database exceptions."""

from __future__ import annotations


class DatabaseError(Exception):
    """Base exception for all database operations."""


class DuplicateEntityError(DatabaseError):
    """Raised when a unique constraint is violated."""

    def __init__(self, message: str, constraint_name: str | None = None) -> None:
        super().__init__(message)
        self.constraint_name = constraint_name


class ForeignKeyViolationError(DatabaseError):
    """Raised when a foreign key constraint is violated."""

    def __init__(self, message: str, constraint_name: str | None = None) -> None:
        super().__init__(message)
        self.constraint_name = constraint_name


class DatabaseConfigurationError(DatabaseError):
    """Raised when the database connection configuration is invalid or unparseable."""

    def __init__(self, message: str, url: str = "") -> None:
        super().__init__(message)
        self.url = url
