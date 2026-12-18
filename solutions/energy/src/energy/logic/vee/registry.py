"""Pure Open-Closed VendorParserRegistry (100% vendor-agnostic; connectors register adapters)."""

from __future__ import annotations

import structlog

from energy.entities.models import HesVendor
from energy.logic.vee.ports.parsers import AmiVendorParserPort
from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError

logger = structlog.get_logger(__name__)


class VendorParserRegistry:
    """Open-Closed registry resolving HES vendor keys to streaming AmiVendorParserPort adapters.

    Starts empty in ``energy_ami`` so the core engine carries zero concrete vendor parser
    imports. Register built-in connectors via ``energy.normalizers.parsers.default_vendor_parser_registry()``
    or custom utility parsers at the Composition Root.
    """

    def __init__(self, initial: tuple[AmiVendorParserPort, ...] = ()) -> None:
        self._parsers: dict[str, AmiVendorParserPort] = {}
        for parser in initial:
            reg_res = self.register(parser)
            if reg_res.is_err:
                raise ValueError(reg_res.unwrap_err().message)

    def _normalize_key(self, parser: AmiVendorParserPort) -> Result[str, DomainError]:
        key = parser.vendor_key.strip().lower()
        if not key:
            return Result.fail(
                ValidationError(
                    code="INVALID_VENDOR_KEY",
                    message="Parser vendor_key must be non-empty.",
                    remediation_hint="Set a non-empty vendor_key on the AmiVendorParserPort implementation.",
                )
            )
        return Result.ok(key)

    def register(self, parser: AmiVendorParserPort) -> Result[AmiVendorParserPort, DomainError]:
        """Register a new vendor parser; fails with DUPLICATE_VENDOR_KEY if already registered."""
        key_res = self._normalize_key(parser)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        if key in self._parsers:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_VENDOR_KEY",
                    message=f"Parser already registered for vendor_key '{key}'.",
                    remediation_hint="Use register_or_replace() to intentionally replace an existing parser.",
                )
            )
        self._parsers[key] = parser
        return Result.ok(parser)

    def register_or_replace(
        self,
        parser: AmiVendorParserPort,
    ) -> Result[AmiVendorParserPort, DomainError]:
        """Register a vendor parser, intentionally replacing any existing binding for its vendor_key."""
        key_res = self._normalize_key(parser)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()
        if key in self._parsers:
            logger.info("vendor_parser_overridden", vendor_key=key)
        self._parsers[key] = parser
        return Result.ok(parser)

    def resolve(self, vendor: HesVendor | str) -> Result[AmiVendorParserPort, DomainError]:
        key = (vendor.value if isinstance(vendor, HesVendor) else vendor).strip().lower()
        found = self._parsers.get(key)
        if found is None:
            return Result.fail(
                NotFoundError(
                    code="UNSUPPORTED_HES_VENDOR",
                    message=f"No AMI parser registered for HES vendor '{vendor}'.",
                    remediation_hint=(
                        "Register a vendor AmiVendorParserPort in VendorParserRegistry "
                        "at the Composition Root."
                    ),
                )
            )
        return Result.ok(found)

    @property
    def registered_vendors(self) -> tuple[str, ...]:
        return tuple(sorted(self._parsers.keys()))
