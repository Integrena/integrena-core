"""Shared Temporal activity error mapping translating typed DomainError into ApplicationError."""

from __future__ import annotations

from typing import NoReturn

from seedwork import DomainError
from temporal.errors import raise_temporal_for_domain_error


def raise_for_domain_error(err: DomainError) -> NoReturn:
    """Translate a typed DomainError into the right Temporal ApplicationError via ErrorCategory."""
    raise_temporal_for_domain_error(err)
