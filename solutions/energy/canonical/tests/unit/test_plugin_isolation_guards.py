"""Focused SRP AST, packaging, boot, and OpenAPI guards enforcing 2-layer API/Worker/Plugin isolation."""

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

_REPO_ROOT = Path(__file__).resolve().parents[5]
_DEP_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*")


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
def test_energy_api_plugin_excludes_host_worker_heavy_imports() -> None:
    forbidden = frozenset(
        {
            "api",
            "worker",
            "energy_worker_plugin",
            "pubsub",
            "sftp",
            "olap",
            "energy_connectors",
            "energy_workflows",
            "duckdb",
            "pyiceberg",
            "confluent_kafka",
        }
    )
    for py_file in _iter_python_files(_REPO_ROOT / "solutions" / "energy" / "api_plugin" / "src"):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"


@pytest.mark.unit
def test_energy_api_plugin_tests_exclude_apps_api_imports() -> None:
    forbidden = frozenset({"api", "worker", "energy_worker_plugin"})
    for py_file in _iter_python_files(_REPO_ROOT / "solutions" / "energy" / "api_plugin" / "tests"):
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
def test_worker_app_excludes_api_plugin_imports() -> None:
    forbidden = frozenset({"energy_api_plugin", "http_api", "fastapi", "uvicorn", "api"})
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "services" / "worker" / "src"):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"


@pytest.mark.unit
def test_energy_worker_plugin_excludes_api_plugin_imports() -> None:
    forbidden = frozenset({"energy_api_plugin", "http_api", "fastapi", "uvicorn", "api"})
    for py_file in _iter_python_files(
        _REPO_ROOT / "solutions" / "energy" / "worker_plugin" / "src"
    ):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"


@pytest.mark.unit
def test_platform_plugins_excludes_fastapi_imports() -> None:
    forbidden = frozenset({"fastapi", "starlette", "http_api", "uvicorn", "replay", "strace"})
    for py_file in _iter_python_files(_REPO_ROOT / "core" / "platform" / "plugins" / "src"):
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"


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
def test_dockerfiles_wire_http_api_plugin_packaging() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    assert "core/platform/http_api/pyproject.toml" in api_df
    assert "--package api --package energy-api-plugin" in api_df
    assert api_df.count("--package api --package energy-api-plugin") == 2
    assert "'http_api'" in api_df
    assert "INTEGRENA_ENABLED_SOLUTIONS" in api_df
    assert "core/platform/http_api/pyproject.toml" in runtime_df
    assert "--package http-api" in runtime_df
    assert "'http_api'" in runtime_df


@pytest.mark.unit
def test_platform_only_boot_loads_zero_energy_modules() -> None:
    probe = (
        "import sys; "
        "from api.main import create_app; "
        "from config import RuntimeSettings; "
        "app = create_app(settings=RuntimeSettings.from_env("
        "{'INTEGRENA_ENV': 'local', 'INTEGRENA_ENABLED_SOLUTIONS': ''})); "
        "leaked = [m for m in sys.modules if m == 'energy' or m.startswith('energy_')]; "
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
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_SOLUTIONS": "energy"}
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
