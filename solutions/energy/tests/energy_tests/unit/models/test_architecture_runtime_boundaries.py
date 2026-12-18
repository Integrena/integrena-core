"""Architectural guard tests for passthrough sandboxes, worker isolation, and runtime boundaries."""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib

import pytest

from ._arch_guard_helpers import (
    _REPO_ROOT,
    _discover_solution_packages,
    _extract_imported_modules,
    _extract_top_level_imports,
)


@pytest.mark.unit
def test_notification_passthrough_modules_exclude_host_io() -> None:
    contracts_file = (
        _REPO_ROOT
        / "core"
        / "platform"
        / "notification"
        / "src"
        / "notification"
        / "temporal"
        / "contracts.py"
    )
    tree = ast.parse(contracts_file.read_text(encoding="utf-8"), filename=str(contracts_file))
    passthrough_values: list[str] | None = None
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "NOTIFICATION_PASSTHROUGH_MODULES"
            and isinstance(node.value, ast.Tuple)
        ):
            passthrough_values = [
                elt.value
                for elt in node.value.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
    assert passthrough_values is not None
    assert "notification.domain" in passthrough_values
    assert "notification.temporal.contracts" in passthrough_values
    for forbidden in (
        "notification.adapters",
        "notification.models",
        "notification.temporal.activities",
        "notification.temporal.trigger",
    ):
        assert forbidden not in passthrough_values


@pytest.mark.unit
def test_energy_workflow_definitions_exclude_host_io() -> None:
    manifest_file = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "manifest.py"
    tree = ast.parse(manifest_file.read_text(encoding="utf-8"), filename=str(manifest_file))
    passthrough_values: list[str] | None = None
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "ENERGY_PASSTHROUGH_MODULES"
            and isinstance(node.value, ast.Tuple)
        ):
            passthrough_values = [
                elt.value
                for elt in node.value.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
    assert passthrough_values == [
        "energy.entities.models",
        "energy.logic.rules",
        "energy.workflows.contracts",
    ]

    wf_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "workflows" / "definitions"
    forbidden_wf_top = {
        "sqlalchemy",
        "asyncpg",
        "httpx",
        "http_client",
        "database",
        "obstore",
        "duckdb",
        "pyiceberg",
        "polars",
        "pyarrow",
        "pubsub",
        "sftp",
    }
    for py_file in sorted(wf_dir.rglob("*.py")):
        imported_top = _extract_top_level_imports(py_file)
        violations = sorted(imported_top & forbidden_wf_top)
        assert not violations, f"{py_file} imports forbidden host I/O modules: {violations}"

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, energy.workflows.definitions; "
                "forbidden = ('sqlalchemy', 'asyncpg', 'httpx', 'http_client', 'database', "
                "'obstore', 'duckdb', 'pyiceberg', 'connections.adapters', 'connections.models'); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'Workflow import loaded host I/O: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.unit
def test_api_main_runtime_import_does_not_load_worker_only_sdks() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, api.main; "
                "forbidden = ("
                "'runtime.worker', 'duckdb', 'pyiceberg', 'confluent_kafka', 'pubsub', 'olap', "
                "'energy.workflows.worker', 'energy.workflows.gateways.hes', "
                "'energy.workflows.gateways.enterprise', 'energy.normalizers.parsers', "
                "'energy.logic.vee.sinks', 'polars'"
                "); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'api.main import loaded worker-only SDKs: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.unit
def test_worker_pyproject_has_zero_solution_dependencies() -> None:
    solution_names: set[str] = set()
    solutions_root = _REPO_ROOT / "solutions"
    for pyproject_file in sorted(solutions_root.rglob("pyproject.toml")):
        data = tomllib.loads(pyproject_file.read_text(encoding="utf-8"))
        pkg_name = str(data.get("project", {}).get("name", "")).strip().lower()
        if pkg_name:
            solution_names.add(pkg_name)
    assert "energy" in solution_names
    worker_pyproject = tomllib.loads(
        (_REPO_ROOT / "core" / "services" / "worker" / "pyproject.toml").read_text(encoding="utf-8")
    )
    deps = worker_pyproject.get("project", {}).get("dependencies", [])
    dep_names = {
        str(d).split("[")[0].split(">")[0].split("<")[0].split("=")[0].strip().lower() for d in deps
    }
    bad = sorted(dep_names & solution_names)
    assert not bad, (
        f"core/services/worker/pyproject.toml must have zero solution dependencies: {bad}"
    )


@pytest.mark.unit
def test_worker_app_has_zero_solution_imports() -> None:
    solution_pkgs = _discover_solution_packages()
    assert solution_pkgs, "Expected at least one solution package under solutions/"
    worker_src = _REPO_ROOT / "core" / "services" / "worker" / "src"
    violations: list[str] = []
    for py_file in sorted(worker_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        bad = sorted(imported & solution_pkgs)
        if bad:
            violations.append(f"{py_file.relative_to(_REPO_ROOT)}: {bad}")
    assert not violations, f"core/services/worker must have zero solution imports: {violations}"


@pytest.mark.unit
def test_energy_store_repositories_have_zero_platform_orm_imports() -> None:
    forbidden_top = frozenset(
        {
            "audit",
            "connections",
            "delivery_ledger",
            "entity_map",
            "webhooks",
            "replay",
            "strace",
            "notification",
        }
    )
    repos_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "entities" / "repositories"
    violations: list[str] = []
    for py_file in sorted(repos_dir.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        bad_top = sorted(imported & forbidden_top)
        if bad_top:
            violations.append(f"{py_file.relative_to(_REPO_ROOT)}: {bad_top}")
        full_mods = _extract_imported_modules(py_file)
        bad_models = sorted(
            m
            for m in full_mods
            if m.endswith(".models") and not m.startswith("energy.entities.models")
        )
        if bad_models:
            violations.append(
                f"{py_file.relative_to(_REPO_ROOT)} imports platform models: {bad_models}"
            )
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "policies":
                for alias in node.names:
                    if alias.name.endswith("Record"):
                        violations.append(
                            f"{py_file.relative_to(_REPO_ROOT)} imports ORM model {alias.name} from policies"
                        )
    assert not violations, (
        f"energy.entities.repositories must not query platform tables directly: {violations}"
    )
