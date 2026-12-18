"""Automated architectural guard tests enforcing 2-layer purity, tach DAG, cloud-agnosticism & observability."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[6]
_FORBIDDEN_CLOUD_SDK_PREFIXES: tuple[str, ...] = (
    "boto3",
    "botocore",
    "azure",
    "google.cloud",
    "google.auth",
    "google.api_core",
)
_FORBIDDEN_OBSERVABILITY_IMPORTS: frozenset[str] = frozenset({"logging"})
_ALLOWED_AMI_TOP_LEVEL_IMPORTS: frozenset[str] = frozenset(sys.stdlib_module_names) | {
    "__future__",
    "seedwork",
    "energy",
    "polars",
    "pyarrow",
    "duckdb",
    "pyiceberg",
    "structlog",
}
_ALLOWED_AMI_STORAGE_MODULES: frozenset[str] = frozenset(
    {"storage", "storage.ports", "storage.codecs"}
)
_FORBIDDEN_API_TOP_LEVEL_IMPORTS: frozenset[str] = frozenset(
    {
        "energy",
        "worker",
        "pubsub",
        "sftp",
        "olap",
        "simulators",
        "alembic",
    }
)
_FORBIDDEN_CONNECTORS_TOP_LEVEL_IMPORTS: frozenset[str] = frozenset(
    {
        "sqlalchemy",
        "fastapi",
        "temporalio",
        "temporal",
        "pubsub",
        "sftp",
        "simulators",
    }
)
_STDLIB_NAMES: frozenset[str] = frozenset(sys.stdlib_module_names) | {"__future__"}


def _iter_src_python_files() -> list[Path]:
    files: list[Path] = []
    for base in (
        _REPO_ROOT / "core",
        _REPO_ROOT / "solutions",
        _REPO_ROOT / "cells",
        _REPO_ROOT / "apps",
    ):
        if not base.exists():
            continue
        for py_file in base.rglob("*.py"):
            if "src" in py_file.parts and "tests" not in py_file.parts:
                files.append(py_file)
    migrations_dir = _REPO_ROOT / "migrations"
    if migrations_dir.exists():
        files.extend(migrations_dir.rglob("*.py"))
    return sorted(files)


def _resolve_relative_module(
    py_file: Path,
    *,
    level: int,
    module: str | None,
    source_root: Path | None = None,
) -> str | None:
    if level <= 0:
        return module
    root = source_root
    if root is None:
        for parent in py_file.parents:
            if parent.name == "src":
                root = parent
                break
    if root is None:
        return module
    rel_parts = list(py_file.relative_to(root).with_suffix("").parts)
    pkg_parts = rel_parts[:-1]
    ascend = level - 1
    if ascend > len(pkg_parts):
        return module
    base_parts = pkg_parts[: len(pkg_parts) - ascend]
    if module:
        base_parts.extend(module.split("."))
    return ".".join(base_parts) if base_parts else None


def _extract_imported_modules(py_file: Path, *, source_root: Path | None = None) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            resolved_base = _resolve_relative_module(
                py_file,
                level=node.level,
                module=node.module,
                source_root=source_root,
            )
            if resolved_base:
                imported.add(resolved_base)
                for alias in node.names:
                    if alias.name != "*":
                        imported.add(f"{resolved_base}.{alias.name}")
    return imported


def _extract_tach_import_targets(
    py_file: Path,
    declared_modules: set[str],
    *,
    source_root: Path,
) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            resolved_base = _resolve_relative_module(
                py_file,
                level=node.level,
                module=node.module,
                source_root=source_root,
            )
            if not resolved_base:
                continue
            for alias in node.names:
                candidate = f"{resolved_base}.{alias.name}"
                if alias.name != "*" and candidate in declared_modules:
                    imported.add(candidate)
                else:
                    imported.add(resolved_base)
    return imported


def _extract_top_level_imports(py_file: Path) -> set[str]:
    return {mod.split(".")[0] for mod in _extract_imported_modules(py_file)}


def _matches_forbidden_prefix(module_name: str, prefixes: tuple[str, ...]) -> bool:
    return any(module_name == prefix or module_name.startswith(f"{prefix}.") for prefix in prefixes)


def _discover_solution_packages() -> frozenset[str]:
    found: set[str] = set()
    solutions_root = _REPO_ROOT / "solutions"
    if not solutions_root.is_dir():
        return frozenset()
    for vertical_dir in solutions_root.iterdir():
        if not vertical_dir.is_dir():
            continue
        direct_src = vertical_dir / "src"
        if direct_src.is_dir():
            for child in direct_src.iterdir():
                if child.is_dir() and (child / "__init__.py").is_file():
                    found.add(child.name)
        for pkg_dir in vertical_dir.iterdir():
            src_dir = pkg_dir / "src"
            if src_dir.is_dir():
                for child in src_dir.iterdir():
                    if child.is_dir() and (child / "__init__.py").is_file():
                        found.add(child.name)
    return frozenset(found)


def _file_to_module_name(py_file: Path, source_root: Path) -> str:
    rel = py_file.relative_to(source_root)
    parts = list(rel.with_suffix("").parts)
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _resolve_tach_owner(module_name: str, declared_modules: set[str]) -> str | None:
    parts = module_name.split(".")
    for idx in range(len(parts), 0, -1):
        candidate = ".".join(parts[:idx])
        if candidate in declared_modules:
            return candidate
    return None
