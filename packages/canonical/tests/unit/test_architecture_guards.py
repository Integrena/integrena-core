"""Automated architectural guard tests enforcing purity, cloud-agnosticism, and observability laws."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[4]
_FORBIDDEN_CLOUD_SDK_PREFIXES: tuple[str, ...] = (
    "boto3",
    "botocore",
    "azure",
    "google.cloud",
    "google.auth",
    "google.api_core",
)
_FORBIDDEN_OBSERVABILITY_IMPORTS: frozenset[str] = frozenset({"logging"})
_FORBIDDEN_AMI_CONNECTOR_DEPS: frozenset[str] = frozenset(
    {
        "obstore",
        "pyiceberg",
        "duckdb",
        "lxml",
        "httpx",
        "zstandard",
        "sqlalchemy",
        "asyncpg",
        "connectors",
        "database",
        "secret_store",
    }
)
_STDLIB_NAMES: frozenset[str] = frozenset(sys.stdlib_module_names) | {"__future__"}


def _iter_src_python_files() -> list[Path]:
    files: list[Path] = []
    for base in (
        _REPO_ROOT / "platform",
        _REPO_ROOT / "packages",
        _REPO_ROOT / "solutions",
        _REPO_ROOT / "apps",
    ):
        if not base.exists():
            continue
        for py_file in base.rglob("*.py"):
            if "src" in py_file.parts and "tests" not in py_file.parts:
                files.append(py_file)
    return sorted(files)


def _extract_imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    return imported


def _extract_top_level_imports(py_file: Path) -> set[str]:
    return {mod.split(".")[0] for mod in _extract_imported_modules(py_file)}


def _matches_forbidden_prefix(module_name: str, prefixes: tuple[str, ...]) -> bool:
    return any(module_name == prefix or module_name.startswith(f"{prefix}.") for prefix in prefixes)


@pytest.mark.unit
def test_seedwork_package_has_zero_external_or_domain_imports() -> None:
    seedwork_src = _REPO_ROOT / "platform" / "seedwork" / "src"
    py_files = sorted(seedwork_src.rglob("*.py"))
    assert py_files, f"Expected seedwork source files under {seedwork_src}"
    allowed = _STDLIB_NAMES | {"seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


@pytest.mark.unit
def test_canonical_package_has_zero_third_party_imports() -> None:
    canonical_src = _REPO_ROOT / "packages" / "canonical" / "src"
    py_files = sorted(canonical_src.rglob("*.py"))
    assert py_files, f"Expected canonical source files under {canonical_src}"
    allowed = _STDLIB_NAMES | {"canonical", "seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


@pytest.mark.unit
def test_domain_agnostic_platform_packages_never_import_canonical() -> None:
    # NOTE: `platform/database` is intentionally excluded until the deferred Energy Vertical
    # Extraction PR splits the 16 Energy ORM tables/repositories into `solutions/energy`.
    domain_agnostic_platform = (
        "seedwork",
        "config",
        "observability",
        "security",
        "authz",
        "secret_store",
        "pubsub",
        "temporal",
        "strace",
        "replay",
    )
    for pkg in domain_agnostic_platform:
        pkg_src = _REPO_ROOT / "platform" / pkg / "src"
        py_files = sorted(pkg_src.rglob("*.py"))
        assert py_files, f"Expected platform source files under {pkg_src}"
        for py_file in py_files:
            imported = _extract_top_level_imports(py_file)
            assert "canonical" not in imported, (
                f"Domain-agnostic platform package '{pkg}' ({py_file}) must not import 'canonical'"
            )


@pytest.mark.unit
def test_temporal_default_passthrough_includes_seedwork_not_canonical() -> None:
    runtime_file = _REPO_ROOT / "platform" / "temporal" / "src" / "temporal" / "runtime.py"
    tree = ast.parse(runtime_file.read_text(encoding="utf-8"), filename=str(runtime_file))
    passthrough_values: list[str] | None = None
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "DEFAULT_PASSTHROUGH_MODULES"
            and isinstance(node.value, ast.Tuple)
        ):
            passthrough_values = [
                elt.value
                for elt in node.value.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
    assert passthrough_values is not None
    assert "seedwork" in passthrough_values
    assert "canonical" not in passthrough_values


@pytest.mark.unit
def test_ami_engine_remains_source_sink_agnostic() -> None:
    ami_src = _REPO_ROOT / "packages" / "ami" / "src"
    py_files = sorted(ami_src.rglob("*.py"))
    assert py_files, f"Expected AMI source files under {ami_src}"
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_AMI_CONNECTOR_DEPS)
        assert not violations, f"{py_file} violates Option B engine purity: {violations}"


@pytest.mark.unit
def test_no_cloud_vendor_sdks_imported_anywhere_in_core() -> None:
    py_files = _iter_src_python_files()
    assert py_files
    for py_file in py_files:
        imported = _extract_imported_modules(py_file)
        violations = sorted(
            mod for mod in imported if _matches_forbidden_prefix(mod, _FORBIDDEN_CLOUD_SDK_PREFIXES)
        )
        assert not violations, f"{py_file} violates cloud-agnostic law by importing: {violations}"


@pytest.mark.unit
def test_no_stdlib_logging_imported_in_core_src() -> None:
    py_files = _iter_src_python_files()
    assert py_files
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_OBSERVABILITY_IMPORTS)
        assert not violations, f"{py_file} imports forbidden stdlib logging: {violations}"
