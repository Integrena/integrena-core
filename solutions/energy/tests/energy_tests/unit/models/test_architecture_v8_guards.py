"""Mechanical CI AST guardrails enforcing v8 3-root contracts, sandbox inits, and test hygiene."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[6]

_FORBIDDEN_TEST_MOCK_NAMES: frozenset[str] = frozenset({"MagicMock", "AsyncMock", "monkeypatch"})
_FORBIDDEN_TENANCY_NAMES: frozenset[str] = frozenset({"tenant_id", "scope_id"})


@pytest.mark.unit
def test_solution_parent_packages_keep_empty_inits() -> None:
    energy_pkg = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    parent_inits = (
        energy_pkg / "__init__.py",
        energy_pkg / "entities" / "__init__.py",
        energy_pkg / "normalizers" / "__init__.py",
        energy_pkg / "logic" / "__init__.py",
        energy_pkg / "logic" / "vee" / "__init__.py",
        energy_pkg / "workflows" / "__init__.py",
        energy_pkg / "workflows" / "gateways" / "__init__.py",
        energy_pkg / "api" / "__init__.py",
    )
    non_empty = [
        f"{p.relative_to(_REPO_ROOT)} ({p.stat().st_size} bytes)"
        for p in parent_inits
        if not p.is_file() or p.stat().st_size != 0
    ]
    assert not non_empty, f"Solution parent __init__.py files must be 0 bytes: {non_empty}"


@pytest.mark.unit
def test_solutions_contain_zero_tenancy_columns() -> None:
    violations: list[str] = []
    solutions_src = _REPO_ROOT / "solutions"
    for py_file in sorted(solutions_src.rglob("*.py")):
        if "__pycache__" in py_file.parts or "tests" in py_file.parts:
            continue
        rel = py_file.relative_to(_REPO_ROOT)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id in _FORBIDDEN_TENANCY_NAMES:
                    violations.append(f"{rel}:{node.lineno} field {node.target.id}")
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id in _FORBIDDEN_TENANCY_NAMES:
                        violations.append(f"{rel}:{node.lineno} assign {target.id}")
            elif isinstance(node, ast.arg) and node.arg in _FORBIDDEN_TENANCY_NAMES:
                violations.append(f"{rel}:{node.lineno} arg {node.arg}")
            elif isinstance(node, ast.Constant) and node.value in _FORBIDDEN_TENANCY_NAMES:
                violations.append(f"{rel}:{node.lineno} literal {node.value!r}")
    assert not violations, f"Vertical solutions must have zero tenancy leakage: {violations}"


@pytest.mark.unit
def test_refactored_tests_forbid_test_doubles() -> None:
    guarded_test_roots = (
        _REPO_ROOT / "core" / "platform" / "runtime" / "tests",
        _REPO_ROOT / "core" / "platform" / "sharding" / "tests",
        _REPO_ROOT / "core" / "platform" / "identity" / "tests",
        _REPO_ROOT / "core" / "control-plane" / "tests",
        _REPO_ROOT / "apps" / "sample_saas" / "tests",
        _REPO_ROOT / "core" / "connectors" / "tests",
        _REPO_ROOT / "core" / "services" / "api" / "tests",
        _REPO_ROOT / "core" / "services" / "worker" / "tests",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "api",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "worker",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "models",
    )
    violations: list[str] = []
    for root_dir in guarded_test_roots:
        for py_file in sorted(root_dir.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Name) and node.id in _FORBIDDEN_TEST_MOCK_NAMES:
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} uses {node.id}"
                    )
                elif isinstance(node, ast.arg) and node.arg == "monkeypatch":
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} requests monkeypatch"
                    )
                elif (
                    isinstance(node, ast.Attribute)
                    and node.attr == "patch"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "mock"
                ):
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} uses mock.patch"
                    )
    assert not violations, f"Forbidden mocks or monkeypatching detected: {violations}"


@pytest.mark.unit
def test_refactored_modules_respect_loc_ceilings() -> None:
    strict_350_roots = (
        _REPO_ROOT / "core" / "platform" / "runtime" / "src",
        _REPO_ROOT / "core" / "platform" / "http_api" / "src",
        _REPO_ROOT / "core" / "platform" / "identity" / "src",
        _REPO_ROOT / "core" / "platform" / "identity" / "tests",
        _REPO_ROOT / "core" / "platform" / "sharding" / "src" / "sharding" / "migrations",
        _REPO_ROOT / "core" / "control-plane" / "src",
        _REPO_ROOT / "core" / "control-plane" / "tests",
        _REPO_ROOT / "apps" / "sample_saas" / "src",
        _REPO_ROOT / "apps" / "sample_saas" / "tests",
        _REPO_ROOT / "core" / "services" / "api" / "tests" / "api_tests",
        _REPO_ROOT / "core" / "services" / "worker" / "src",
        _REPO_ROOT / "core" / "services" / "worker" / "tests",
        _REPO_ROOT / "core" / "services" / "api" / "src" / "api" / "routers" / "workflows",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "entities" / "tables",
    )
    repos_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "entities" / "repositories"
    strict_350_files = (
        repos_dir / "_master_upsert.py",
        repos_dir / "consumer_repository.py",
        repos_dir / "premise_repository.py",
        repos_dir / "service_point_repository.py",
        repos_dir / "meter_hes_binding_repository.py",
        repos_dir / "grid_topology_repository.py",
        repos_dir / "meter_asset_repository.py",
    )
    oversized: list[str] = []
    candidate_files: list[Path] = [
        py_file
        for root_dir in strict_350_roots
        for py_file in sorted(root_dir.rglob("*.py"))
        if "__pycache__" not in py_file.parts
    ]
    candidate_files.extend(strict_350_files)
    for py_file in candidate_files:
        loc = len(py_file.read_text(encoding="utf-8").splitlines())
        if loc > 350:
            oversized.append(f"{py_file.relative_to(_REPO_ROOT)} ({loc} LOC)")
    assert not oversized, f"Modules exceeding 350 LOC ceiling: {oversized}"
