"""Automated architectural guard tests enforcing purity, cloud-agnosticism, and observability laws."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[4]
_FORBIDDEN_CLOUD_SDKS: frozenset[str] = frozenset({"boto3", "botocore", "azure", "google"})
_FORBIDDEN_OBSERVABILITY_IMPORTS: frozenset[str] = frozenset({"logging"})
_STDLIB_NAMES: frozenset[str] = frozenset(sys.stdlib_module_names) | {"__future__"}


def _iter_src_python_files() -> list[Path]:
    files: list[Path] = []
    for base in (_REPO_ROOT / "packages", _REPO_ROOT / "apps"):
        if not base.exists():
            continue
        for py_file in base.rglob("*.py"):
            if "src" in py_file.parts and "tests" not in py_file.parts:
                files.append(py_file)
    return sorted(files)


def _extract_top_level_imports(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    return imported


def test_canonical_package_has_zero_third_party_imports() -> None:
    canonical_src = _REPO_ROOT / "packages" / "integrena-canonical" / "src"
    allowed = _STDLIB_NAMES | {"integrena_canonical"}
    for py_file in sorted(canonical_src.rglob("*.py")):
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


def test_no_cloud_vendor_sdks_imported_anywhere_in_core() -> None:
    for py_file in _iter_src_python_files():
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_CLOUD_SDKS)
        assert not violations, f"{py_file} violates cloud-agnostic law by importing: {violations}"


def test_no_stdlib_logging_imported_in_core_src() -> None:
    for py_file in _iter_src_python_files():
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_OBSERVABILITY_IMPORTS)
        assert not violations, f"{py_file} imports forbidden stdlib logging: {violations}"
