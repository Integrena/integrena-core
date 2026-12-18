"""Pure-stdlib lazy callable reference & safe resolver (zero framework or I/O dependencies)."""

from __future__ import annotations

import importlib
import keyword
import re
from dataclasses import dataclass

from seedwork.errors import DomainError, InternalError, NotFoundError, ValidationError
from seedwork.result import Result

_MODULE_SEGMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class CallableRef:
    """Declarative dotted reference to a lazily imported Python callable or attribute."""

    module_path: str
    attribute_name: str

    def __post_init__(self) -> None:
        clean_mod = self.module_path.strip()
        clean_attr = self.attribute_name.strip()
        if not clean_mod:
            raise ValueError("CallableRef.module_path must be non-empty.")
        segments = clean_mod.split(".")
        if any(not _MODULE_SEGMENT_RE.fullmatch(seg) or keyword.iskeyword(seg) for seg in segments):
            raise ValueError(
                f"CallableRef.module_path '{clean_mod}' must be a valid dotted Python module path."
            )
        if (
            not clean_attr
            or not _MODULE_SEGMENT_RE.fullmatch(clean_attr)
            or keyword.iskeyword(clean_attr)
        ):
            raise ValueError(
                f"CallableRef.attribute_name '{clean_attr}' must be a valid Python identifier."
            )
        object.__setattr__(self, "module_path", clean_mod)
        object.__setattr__(self, "attribute_name", clean_attr)

    @property
    def spec(self) -> str:
        """Canonical ``module.path:attribute_name`` string representation."""
        return f"{self.module_path}:{self.attribute_name}"

    @classmethod
    def parse(cls, raw: str) -> Result[CallableRef, DomainError]:
        """Parse a ``module.path:attribute_name`` string into a validated ``CallableRef``."""
        clean = raw.strip()
        if ":" not in clean:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALLABLE_REF",
                    message=f"Callable reference '{clean}' must use 'module.path:attribute_name' format.",
                    remediation_hint="Provide a reference like 'my_package.module:build_client'.",
                )
            )
        mod_part, attr_part = clean.split(":", 1)
        try:
            return Result.ok(cls(module_path=mod_part, attribute_name=attr_part))
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_CALLABLE_REF",
                    message=str(exc),
                    remediation_hint="Use valid Python identifiers for both module_path and attribute_name.",
                )
            )


def resolve_callable_ref(ref: CallableRef) -> Result[object, DomainError]:
    """Lazily import ``ref.module_path`` and resolve ``ref.attribute_name`` without ``getattr()``."""
    try:
        module = importlib.import_module(ref.module_path)
    except ModuleNotFoundError as exc:
        return Result.fail(
            NotFoundError(
                code="CALLABLE_REF_MODULE_NOT_FOUND",
                message=f"Module '{ref.module_path}' could not be imported: {exc}",
                remediation_hint="Verify the target package or optional extra is installed.",
            )
        )
    except Exception as exc:  # noqa: BLE001 — Fail-closed boundary for broken plugin/connector module imports
        return Result.fail(
            InternalError(
                code="CALLABLE_REF_IMPORT_FAILED",
                message=f"Importing module '{ref.module_path}' raised {type(exc).__name__}: {exc}",
                remediation_hint="Inspect module import-time errors in the target package.",
            )
        )
    namespace = vars(module)
    if ref.attribute_name not in namespace:
        return Result.fail(
            NotFoundError(
                code="CALLABLE_REF_ATTRIBUTE_NOT_FOUND",
                message=f"Attribute '{ref.attribute_name}' was not found in module '{ref.module_path}'.",
                remediation_hint="Verify the exported symbol name matches CallableRef.attribute_name.",
            )
        )
    target = namespace[ref.attribute_name]
    if not callable(target):
        return Result.fail(
            ValidationError(
                code="CALLABLE_REF_NOT_CALLABLE",
                message=f"Target '{ref.spec}' is not callable (got {type(target).__name__}).",
                remediation_hint="Point CallableRef at a callable function, class, or factory.",
            )
        )
    return Result.ok(target)


__all__ = ["CallableRef", "resolve_callable_ref"]
