"""Automated architectural guard tests enforcing 2-layer purity, tach DAG, cloud-agnosticism & observability."""

from __future__ import annotations

import ast
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[5]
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
    "energy_canonical",
    "energy_ami",
    "polars",
    "pyarrow",
    "structlog",
}
_ALLOWED_AMI_STORAGE_MODULES: frozenset[str] = frozenset(
    {"storage", "storage.ports", "storage.codecs"}
)
_FORBIDDEN_API_TOP_LEVEL_IMPORTS: frozenset[str] = frozenset(
    {
        "energy_workflows",
        "energy_worker_plugin",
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
        "energy_store",
        "energy_workflows",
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


@pytest.mark.unit
def test_strict_two_layer_layout_has_no_packages_directory() -> None:
    forbidden_legacy_dirs = (
        (_REPO_ROOT / "packages", "core/platform/, core/services/, or solutions/<vertical>/"),
        (_REPO_ROOT / "platform", "core/platform/"),
        (_REPO_ROOT / "apps" / "api", "core/services/api/"),
        (_REPO_ROOT / "apps" / "worker", "core/services/worker/"),
        (_REPO_ROOT / "apps" / "web", "core/services/web/"),
    )
    for legacy_dir, replacement in forbidden_legacy_dirs:
        if legacy_dir.exists():
            non_cache_files = [
                p
                for p in legacy_dir.rglob("*")
                if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
            ]
            assert not non_cache_files, (
                f"Legacy directory '{legacy_dir.relative_to(_REPO_ROOT)}' must not contain files; "
                f"use {replacement} (found: {non_cache_files[:5]})."
            )


@pytest.mark.unit
def test_tach_cross_package_dependency_graph_is_strictly_enforced() -> None:
    """Parse tach.toml and verify EVERY first-party import (same-root & cross-root) against depends_on."""
    tach_data = tomllib.loads((_REPO_ROOT / "tach.toml").read_text(encoding="utf-8"))
    source_roots = [_REPO_ROOT / rel for rel in tach_data["source_roots"]]
    modules_cfg: dict[str, set[str]] = {
        entry["path"]: set(entry.get("depends_on", ())) for entry in tach_data["modules"]
    }
    declared_modules = set(modules_cfg.keys())
    workspace_roots = {m.split(".")[0] for m in declared_modules}

    violations: list[str] = []
    for src_root in source_roots:
        assert src_root.is_dir(), f"tach.toml source_root does not exist: {src_root}"
        for py_file in sorted(src_root.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            full_mod = _file_to_module_name(py_file, src_root)
            owner = _resolve_tach_owner(full_mod, declared_modules)
            if owner is None:
                violations.append(f"{py_file}: module '{full_mod}' has no owner in tach.toml")
                continue
            allowed = modules_cfg[owner]
            for imported_mod in sorted(
                _extract_tach_import_targets(py_file, declared_modules, source_root=src_root)
            ):
                top = imported_mod.split(".")[0]
                if top not in workspace_roots:
                    continue
                target_owner = _resolve_tach_owner(imported_mod, declared_modules)
                if target_owner is None or target_owner == owner:
                    continue
                if target_owner in allowed:
                    continue
                rel_path = py_file.relative_to(_REPO_ROOT)
                violations.append(
                    f"{rel_path}: '{owner}' imports '{imported_mod}' (owner='{target_owner}'), "
                    f"which is not in tach.toml depends_on={sorted(allowed)}"
                )
    assert not violations, "Cross-package tach.toml boundary violations:\n" + "\n".join(violations)


@pytest.mark.unit
def test_seedwork_package_has_zero_external_or_domain_imports() -> None:
    seedwork_src = _REPO_ROOT / "core" / "platform" / "seedwork" / "src"
    py_files = sorted(seedwork_src.rglob("*.py"))
    assert py_files, f"Expected seedwork source files under {seedwork_src}"
    allowed = _STDLIB_NAMES | {"seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


@pytest.mark.unit
def test_canonical_package_has_zero_third_party_imports() -> None:
    canonical_src = _REPO_ROOT / "solutions" / "energy" / "canonical" / "src"
    py_files = sorted(canonical_src.rglob("*.py"))
    assert py_files, f"Expected canonical source files under {canonical_src}"
    allowed = _STDLIB_NAMES | {"energy_canonical", "seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


@pytest.mark.unit
def test_all_platform_packages_are_strictly_domain_agnostic() -> None:
    solution_pkgs = _discover_solution_packages()
    assert "energy_canonical" in solution_pkgs
    forbidden = solution_pkgs | {"api", "worker", "simulators"}
    platform_root = _REPO_ROOT / "core" / "platform"
    platform_pkgs = sorted(
        p.name
        for p in platform_root.iterdir()
        if p.is_dir() and (p / "pyproject.toml").is_file() and (p / "src").is_dir()
    )
    assert "database" in platform_pkgs
    assert len(platform_pkgs) >= 22
    for pkg in platform_pkgs:
        for subdir in ("src", "tests"):
            pkg_dir = platform_root / pkg / subdir
            if not pkg_dir.is_dir():
                continue
            py_files = sorted(pkg_dir.rglob("*.py"))
            if subdir == "src":
                assert py_files, f"Expected platform source files under {pkg_dir}"
            for py_file in py_files:
                imported = _extract_top_level_imports(py_file)
                violations = sorted(imported & forbidden)
                assert not violations, (
                    f"Domain-agnostic platform package '{pkg}' ({py_file}) "
                    f"must not import vertical/app/simulator packages: {violations}"
                )


@pytest.mark.unit
def test_apps_api_enforces_worker_and_test_isolation() -> None:
    api_src = _REPO_ROOT / "core" / "services" / "api" / "src"
    py_files = sorted(api_src.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_API_TOP_LEVEL_IMPORTS)
        assert not violations, (
            f"core/services/api ({py_file}) imports forbidden modules: {violations}"
        )


@pytest.mark.unit
def test_production_code_never_imports_simulators() -> None:
    for py_file in _iter_src_python_files():
        imported = _extract_top_level_imports(py_file)
        assert "simulators" not in imported, f"Production file {py_file} must not import simulators"


@pytest.mark.unit
def test_platform_database_defines_zero_orm_tables() -> None:
    db_src = _REPO_ROOT / "core" / "platform" / "database" / "src"
    py_files = sorted(db_src.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "__tablename__":
                        raise AssertionError(
                            f"core/platform/database ({py_file}) must not define ORM tables (__tablename__)."
                        )
            elif (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.target.id == "__tablename__"
            ) or (isinstance(node, ast.FunctionDef) and node.name == "__tablename__"):
                raise AssertionError(
                    f"core/platform/database ({py_file}) must not define ORM tables (__tablename__)."
                )


@pytest.mark.unit
def test_platform_hexagonal_domains_are_pure_zero_io() -> None:
    pure_domain_pkgs = (
        "strace",
        "replay",
        "authz",
        "pubsub",
        "notification",
        "audit",
        "connections",
        "delivery_ledger",
        "entity_map",
        "webhooks",
        "policies",
    )
    for pkg in pure_domain_pkgs:
        pkg_root = _REPO_ROOT / "core" / "platform" / pkg / "src" / pkg
        domain_dir = pkg_root / "domain"
        domain_file = pkg_root / "domain.py"
        if domain_dir.is_dir():
            py_files = sorted(domain_dir.rglob("*.py"))
        elif domain_file.is_file():
            py_files = [domain_file]
        else:
            py_files = []
        assert py_files, f"Expected domain source files under {domain_dir} or {domain_file}"
        for py_file in py_files:
            violations: list[str] = []
            for mod in sorted(_extract_imported_modules(py_file)):
                top = mod.split(".")[0]
                if top in _STDLIB_NAMES or top == "seedwork":
                    continue
                if mod == f"{pkg}.domain" or mod.startswith(f"{pkg}.domain."):
                    continue
                violations.append(mod)
            assert not violations, (
                f"Platform hexagonal domain '{pkg}.domain' ({py_file}) "
                f"must remain pure (zero I/O/ORM/sibling adapters): {violations}"
            )

    ports_allowed_extras: dict[str, set[str]] = {
        "http_client": {"security"},
    }
    for pkg in ("storage", "sftp", "http_client", "olap"):
        pkg_root = _REPO_ROOT / "core" / "platform" / pkg / "src" / pkg
        ports_dir = pkg_root / "ports"
        ports_file = pkg_root / "ports.py"
        if ports_dir.is_dir():
            py_files = sorted(ports_dir.rglob("*.py"))
        elif ports_file.is_file():
            py_files = [ports_file]
        else:
            py_files = []
        assert py_files, f"Expected pure ports module under {ports_dir} or {ports_file}"
        extras = ports_allowed_extras.get(pkg, set())
        for py_file in py_files:
            violations = []
            for mod in sorted(_extract_imported_modules(py_file)):
                top = mod.split(".")[0]
                if top in _STDLIB_NAMES or top == "seedwork" or top in extras:
                    continue
                if mod == f"{pkg}.ports" or mod.startswith(f"{pkg}.ports."):
                    continue
                violations.append(mod)
            assert not violations, (
                f"Platform ports module '{pkg}.ports' ({py_file}) "
                f"must remain pure (zero I/O/ORM): {violations}"
            )


@pytest.mark.unit
def test_temporal_default_passthrough_includes_seedwork_not_canonical() -> None:
    runtime_file = _REPO_ROOT / "core" / "platform" / "temporal" / "src" / "temporal" / "runtime.py"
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
    assert "temporal.registry" in passthrough_values
    assert "canonical" not in passthrough_values
    assert "energy_canonical" not in passthrough_values
    for forbidden in (
        "temporal",
        "temporal.discovery",
        "temporal.runtime",
        "temporal.replayer",
        "temporal.schedules",
    ):
        assert forbidden not in passthrough_values


@pytest.mark.unit
def test_energy_ami_remains_source_sink_agnostic() -> None:
    ami_src = _REPO_ROOT / "solutions" / "energy" / "ami" / "src"
    py_files = sorted(ami_src.rglob("*.py"))
    assert py_files, f"Expected AMI source files under {ami_src}"
    for py_file in py_files:
        violations: list[str] = []
        for mod in sorted(_extract_imported_modules(py_file)):
            top = mod.split(".")[0]
            if top == "storage":
                if (
                    not any(
                        mod == allowed_mod or mod.startswith(f"{allowed_mod}.")
                        for allowed_mod in _ALLOWED_AMI_STORAGE_MODULES
                        if allowed_mod != "storage"
                    )
                    and mod != "storage"
                ):
                    violations.append(mod)
            elif top not in _ALLOWED_AMI_TOP_LEVEL_IMPORTS:
                violations.append(mod)
        assert not violations, f"{py_file} violates energy_ami allowlist purity: {violations}"


@pytest.mark.unit
def test_energy_connectors_forbids_web_orm_and_workflow_frameworks() -> None:
    conn_src = _REPO_ROOT / "solutions" / "energy" / "connectors" / "src"
    py_files = sorted(conn_src.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_CONNECTORS_TOP_LEVEL_IMPORTS)
        assert not violations, (
            f"energy_connectors ({py_file}) imports forbidden modules: {violations}"
        )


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


@pytest.mark.unit
def test_local_cell_config_uses_rustfs_without_legacy_minio() -> None:
    compose_text = (_REPO_ROOT / "docker" / "docker-compose.local.yml").read_text(encoding="utf-8")
    env_example_text = (_REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    settings_text = (
        _REPO_ROOT / "core" / "platform" / "config" / "src" / "config" / "settings.py"
    ).read_text(encoding="utf-8")
    assert "minio" not in compose_text.lower()
    assert "minio" not in env_example_text.lower()
    assert "minio" not in settings_text.lower()
    assert "rustfs:" in compose_text


@pytest.mark.unit
def test_local_compose_gates_temporal_ui_under_debug_profile() -> None:
    compose_text = (_REPO_ROOT / "docker" / "docker-compose.local.yml").read_text(encoding="utf-8")
    assert 'profiles: ["debug", "full"]' in compose_text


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
def test_energy_passthrough_modules_and_workflows_exclude_host_io() -> None:
    wf_init = (
        _REPO_ROOT
        / "solutions"
        / "energy"
        / "workflows"
        / "src"
        / "energy_workflows"
        / "workflows"
        / "__init__.py"
    )
    tree = ast.parse(wf_init.read_text(encoding="utf-8"), filename=str(wf_init))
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
    assert passthrough_values == ["energy_canonical", "energy_workflows.contracts"]

    wf_dir = wf_init.parent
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
        "energy_store",
        "energy_connectors",
        "energy_ami",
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
                "import sys, energy_workflows.workflows; "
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
                "'plugins.worker', 'duckdb', 'pyiceberg', 'confluent_kafka', 'pubsub', 'olap', "
                "'energy_workflows', 'energy_worker_plugin', 'energy_connectors', "
                "'energy_connectors.hes', 'energy_connectors.enterprise', "
                "'energy_connectors.parsers', 'energy_connectors.sinks'"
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
    assert "energy-canonical" in solution_names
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
    repos_dir = (
        _REPO_ROOT / "solutions" / "energy" / "store" / "src" / "energy_store" / "repositories"
    )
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
            m for m in full_mods if m.endswith(".models") and not m.startswith("energy_store.")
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
        f"energy_store/repositories must not query platform tables directly: {violations}"
    )


@pytest.mark.unit
def test_platform_plugins_has_zero_pubsub_or_solution_imports() -> None:
    solution_pkgs = _discover_solution_packages()
    forbidden = solution_pkgs | {
        "pubsub",
        "fastapi",
        "sftp",
        "olap",
        "confluent_kafka",
        "alembic",
        "worker",
        "simulators",
    }
    plugins_src = _REPO_ROOT / "core" / "platform" / "plugins" / "src"
    for py_file in sorted(plugins_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        bad = sorted(imported & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"
    api_mod_imports = _extract_imported_modules(plugins_src / "plugins" / "api.py")
    forbidden_api_prefixes = ("plugins.worker", "temporal.runtime", "database")
    bad_api_mods = sorted(
        m
        for m in api_mod_imports
        if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_api_prefixes)
    )
    assert not bad_api_mods, f"plugins/api.py imports worker-only modules: {bad_api_mods}"
    loader_file = plugins_src / "plugins" / "loader.py"
    loader_imports = _extract_top_level_imports(loader_file)
    non_stdlib = sorted(loader_imports - _STDLIB_NAMES)
    assert not non_stdlib, f"plugins/loader.py must remain 100% stdlib (found: {non_stdlib})"


@pytest.mark.unit
def test_platform_authz_contains_zero_utility_symbols() -> None:
    legacy_tokens = (
        "UtilityCapability",
        "StandardUtilityRole",
        "UTILITY_CAPABILITY_CATALOG",
        "BUILTIN_UTILITY_ROLES",
        "expandUtilityClaimsToCapabilities",
    )
    roots = (
        _REPO_ROOT / "core" / "platform",
        _REPO_ROOT / "solutions",
        _REPO_ROOT / "core" / "services" / "api" / "src",
        _REPO_ROOT / "core" / "services" / "worker" / "src",
        _REPO_ROOT / "core" / "services" / "web" / "src",
    )
    violations: list[str] = []
    for root in roots:
        if not root.exists():
            continue
        for src_file in sorted(root.rglob("*")):
            if (
                not src_file.is_file()
                or src_file.suffix not in {".py", ".ts", ".tsx"}
                or "tests" in src_file.parts
                or "__pycache__" in src_file.parts
            ):
                continue
            text = src_file.read_text(encoding="utf-8")
            for token in legacy_tokens:
                if token in text:
                    violations.append(f"{src_file.relative_to(_REPO_ROOT)} contains '{token}'")
    assert not violations, "Legacy utility authz symbols remain:\n" + "\n".join(violations)

    forbidden_authz_vocab = ("nerc cip", "outage", "feeder", "meter", "utility")
    authz_src = _REPO_ROOT / "core" / "platform" / "authz" / "src"
    vocab_violations: list[str] = []
    for py_file in sorted(authz_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        lowered = py_file.read_text(encoding="utf-8").lower()
        for word in forbidden_authz_vocab:
            if word in lowered:
                vocab_violations.append(f"{py_file.relative_to(_REPO_ROOT)} contains '{word}'")
    assert not vocab_violations, (
        "Vertical vocabulary leaked into core/platform/authz/src:\n" + "\n".join(vocab_violations)
    )


@pytest.mark.unit
def test_api_plugin_has_zero_worker_or_workflow_imports() -> None:
    forbidden_top = frozenset(
        {
            "energy_connectors",
            "energy_workflows",
            "energy_worker_plugin",
            "worker",
            "pubsub",
            "sftp",
            "olap",
            "duckdb",
            "pyiceberg",
            "confluent_kafka",
            "alembic",
            "simulators",
        }
    )
    api_plugin_src = _REPO_ROOT / "solutions" / "energy" / "api_plugin" / "src"
    for py_file in sorted(api_plugin_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad_top = sorted(_extract_top_level_imports(py_file) & forbidden_top)
        assert not bad_top, (
            f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad_top}"
        )
        full_imports = _extract_imported_modules(py_file)
        bad_sub = sorted(
            m for m in full_imports if m == "plugins.worker" or m.startswith("plugins.worker.")
        )
        assert not bad_sub, f"{py_file.relative_to(_REPO_ROOT)} imports plugins.worker: {bad_sub}"


@pytest.mark.unit
def test_dockerfiles_enforce_plugin_container_isolation() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    for expected in (
        "'energy_worker_plugin'",
        "'energy_connectors'",
        "'duckdb'",
        "'pyiceberg'",
        "'plugins.worker'",
        "'energy_api_plugin'",
        "'plugins'",
        "/app/core/platform/ui",
        "/app/core/platform/pubsub",
        "/app/core/platform/sftp",
        "/app/core/platform/olap",
        "/app/core/services/worker",
        "/app/core/services/web",
        "/app/solutions/energy/worker_plugin",
        "/app/solutions/energy/connectors",
        "integrena.api_plugins",
        "integrena.worker_plugins",
        "import api.main",
    ):
        assert expected in api_df, f"Dockerfile.api missing isolation guard token: {expected}"

    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    for expected in (
        "--package plugins",
        "--package energy-api-plugin",
        "--package energy-worker-plugin",
        "'energy_worker_plugin'",
        "/app/core/platform/ui",
        "/app/core/services/web",
        "integrena.api_plugins",
        "integrena.worker_plugins",
    ):
        assert expected in runtime_df, f"Dockerfile.runtime missing token: {expected}"
