"""Focused SRP AST, packaging, boot, and OpenAPI guards enforcing API/Worker/Module isolation."""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from api.main import create_app
from config import RuntimeSettings

_REPO_ROOT = Path(__file__).resolve().parents[6]
_DEP_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*")


def _imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
                found.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
            found.add(node.module.split(".", 1)[0])
    return found


def _top_level_imports(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module.split(".", 1)[0])
    return found


def _iter_python_files(root: Path) -> list[Path]:
    return [p for p in sorted(root.rglob("*.py")) if "__pycache__" not in p.parts]


def _normalize_dist_name(spec: str) -> str:
    match = _DEP_NAME_RE.match(spec.strip())
    return match.group(0).lower().replace("_", "-") if match else spec.strip().lower()


@pytest.mark.unit
def test_apps_api_has_zero_energy_imports() -> None:
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "services" / "api" / "src"):
        bad = sorted(
            mod
            for mod in _top_level_imports(py_file)
            if mod == "energy" or mod.startswith("energy_")
        )
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports Energy modules: {bad}"


@pytest.mark.unit
def test_apps_api_tests_have_zero_energy_imports() -> None:
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "services" / "api" / "tests"):
        bad = sorted(
            mod
            for mod in _top_level_imports(py_file)
            if mod == "energy" or mod.startswith("energy_")
        )
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports Energy modules: {bad}"


@pytest.mark.unit
def test_energy_api_subpackage_excludes_host_worker_heavy_imports() -> None:
    forbidden_top = frozenset(
        {
            "api",
            "worker",
            "pubsub",
            "sftp",
            "olap",
            "polars",
            "duckdb",
            "pyiceberg",
            "confluent_kafka",
        }
    )
    for py_file in _iter_python_files(
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "api"
    ):
        bad = sorted(_top_level_imports(py_file) & forbidden_top)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"
        mods = _imported_modules(py_file)
        bad_sub = sorted(
            m
            for m in mods
            if m.startswith("energy.workflows")
            or m.startswith("energy.normalizers")
            or m.startswith("runtime.worker")
        )
        assert not bad_sub, (
            f"{py_file.relative_to(_REPO_ROOT)} imports worker subpackages: {bad_sub}"
        )


@pytest.mark.unit
def test_energy_api_tests_exclude_host_api_imports() -> None:
    forbidden = frozenset({"api", "worker"})
    for py_file in _iter_python_files(
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "api"
    ):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports host modules: {bad}"


@pytest.mark.unit
def test_platform_http_api_excludes_vertical_worker_imports() -> None:
    forbidden = frozenset(
        {"uvicorn", "strace", "pubsub", "sftp", "olap", "api", "worker", "energy"}
    )
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "platform" / "http_api" / "src"):
        imports = _top_level_imports(py_file)
        bad = sorted((imports & forbidden) | {mod for mod in imports if mod.startswith("energy_")})
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"


@pytest.mark.unit
def test_worker_app_excludes_api_imports() -> None:
    forbidden = frozenset({"http_api", "fastapi", "uvicorn", "api"})
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "services" / "worker" / "src"):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"


@pytest.mark.unit
def test_energy_solution_core_excludes_api_imports() -> None:
    forbidden = frozenset({"http_api", "fastapi", "uvicorn", "api"})
    energy_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    for subdir in ("entities", "normalizers", "logic", "workflows"):
        for py_file in _iter_python_files(energy_src / subdir):
            bad = sorted(_top_level_imports(py_file) & forbidden)
            assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"
            mods = _imported_modules(py_file)
            bad_api = sorted(m for m in mods if m == "energy.api" or m.startswith("energy.api."))
            assert not bad_api, f"{py_file.relative_to(_REPO_ROOT)} imports energy.api: {bad_api}"


@pytest.mark.unit
def test_energy_parent_inits_remain_empty_for_container_isolation() -> None:
    energy_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    parent_inits = (
        energy_src / "__init__.py",
        energy_src / "entities" / "__init__.py",
        energy_src / "normalizers" / "__init__.py",
        energy_src / "logic" / "__init__.py",
        energy_src / "logic" / "vee" / "__init__.py",
        energy_src / "workflows" / "__init__.py",
        energy_src / "workflows" / "gateways" / "__init__.py",
        energy_src / "api" / "__init__.py",
    )
    for init_file in parent_inits:
        assert init_file.is_file(), f"Missing parent __init__.py: {init_file}"
        content = init_file.read_text(encoding="utf-8").strip()
        assert content == "", f"Parent {init_file.relative_to(_REPO_ROOT)} MUST remain empty"


@pytest.mark.unit
def test_apps_api_pyproject_has_zero_energy_dependencies() -> None:
    raw = (_REPO_ROOT / "core" / "services" / "api" / "pyproject.toml").read_text(encoding="utf-8")
    parsed = tomllib.loads(raw)
    project = parsed.get("project", {})
    deps = project.get("dependencies", [])
    bad_deps = [
        spec
        for spec in deps
        if isinstance(spec, str)
        and (
            _normalize_dist_name(spec) == "energy"
            or _normalize_dist_name(spec).startswith("energy-")
        )
    ]
    assert not bad_deps, (
        f"core/services/api/pyproject.toml must not depend on Energy packages: {bad_deps}"
    )

    uv_sources = parsed.get("tool", {}).get("uv", {}).get("sources", {})
    bad_sources = [
        name
        for name in uv_sources
        if isinstance(name, str)
        and (
            _normalize_dist_name(name) == "energy"
            or _normalize_dist_name(name).startswith("energy-")
        )
    ]
    assert not bad_sources, (
        f"core/services/api/pyproject.toml uv.sources must not reference Energy packages: {bad_sources}"
    )


@pytest.mark.unit
def test_dockerfiles_wire_runtime_container_packaging() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    assert "core/platform/runtime/pyproject.toml" in api_df
    assert "core/platform/http_api/pyproject.toml" in api_df
    assert "--package api --package energy --package connectors --extra api" in api_df
    assert api_df.count("--package api --package energy --package connectors --extra api") == 2
    assert "'http_api'" in api_df
    assert "INTEGRENA_ENABLED_MODULES" in api_df
    assert "core/platform/runtime/pyproject.toml" in runtime_df
    assert "--package worker" in runtime_df
    assert "--package energy" in runtime_df
    assert "--package api" not in runtime_df
    assert "--package http-api" not in runtime_df


@pytest.mark.unit
def test_platform_only_boot_loads_zero_energy_modules() -> None:
    probe = (
        "import sys; "
        "from api.main import create_app; "
        "from config import RuntimeSettings; "
        "app = create_app(settings=RuntimeSettings.from_env("
        "{'INTEGRENA_ENV': 'local', 'INTEGRENA_ENABLED_MODULES': ''})); "
        "leaked = [m for m in sys.modules if m == 'energy' or m.startswith('energy.')]; "
        "assert not leaked, f'leaked energy modules: {leaked}'; "
        "paths = set(app.openapi()['paths'].keys()); "
        "assert '/healthz' in paths and '/api/v1/pipelines' in paths; "
        "assert '/api/v1/batches' not in paths and '/api/v1/health/overview' not in paths"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"Platform-only boot probe failed:\n{proc.stderr}\n{proc.stdout}"


@pytest.mark.unit
def test_energy_enabled_boot_exposes_83_openapi_operations() -> None:
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        )
    )
    schema = app.openapi()
    http_methods = {"get", "post", "put", "patch", "delete", "head", "options"}
    op_signatures: dict[tuple[str, str], tuple[tuple[str, ...], str | None]] = {}
    for path, methods in schema["paths"].items():
        for method, operation in methods.items():
            if method.lower() in http_methods:
                op_signatures[(method.lower(), path)] = (
                    tuple(operation.get("tags", ())),
                    operation.get("operationId"),
                )
    assert len(op_signatures) == 83
    expected_vertical_routes: tuple[tuple[str, str, tuple[str, ...], str], ...] = (
        (
            "get",
            "/api/v1/health/overview",
            ("health",),
            "get_health_overview_api_v1_health_overview_get",
        ),
        ("get", "/api/v1/batches", ("batches",), "list_batches_api_v1_batches_get"),
        ("get", "/api/v1/extractions", ("extractions",), "list_extractions_api_v1_extractions_get"),
        (
            "get",
            "/api/v1/meter-events",
            ("meter_events",),
            "list_meter_events_api_v1_meter_events_get",
        ),
        (
            "get",
            "/api/v1/energy/calendar",
            ("energy-operations",),
            "list_calendar_events_api_v1_energy_calendar_get",
        ),
        (
            "post",
            "/api/v1/energy/calendar",
            ("energy-operations",),
            "create_calendar_event_api_v1_energy_calendar_post",
        ),
        ("get", "/api/v1/lineage/search", ("lineage",), "search_lineage_api_v1_lineage_search_get"),
        ("get", "/api/v1/data/entities", ("data",), "list_data_entities_api_v1_data_entities_get"),
        (
            "get",
            "/api/v1/connections/{connection_id}/entities/{entity_id}/records",
            ("connections",),
            "list_connection_entity_records_api_v1_connections__connection_id__entities__entity_id__records_get",
        ),
    )
    for method, path, expected_tags, expected_op_id in expected_vertical_routes:
        assert (method, path) in op_signatures, f"Missing OpenAPI route: {method.upper()} {path}"
        tags, op_id = op_signatures[(method, path)]
        assert tags == expected_tags, f"Unexpected tags for {method.upper()} {path}: {tags}"
        assert op_id == expected_op_id, (
            f"Unexpected operationId for {method.upper()} {path}: {op_id}"
        )
