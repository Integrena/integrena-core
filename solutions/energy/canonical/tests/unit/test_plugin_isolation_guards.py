"""Focused SRP AST & Dockerfile guards enforcing API/Worker/Plugin container isolation."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[5]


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


@pytest.mark.unit
def test_worker_app_excludes_api_plugin_imports() -> None:
    forbidden = frozenset({"energy_api_plugin", "http_api", "fastapi", "uvicorn", "api"})
    worker_src = _REPO_ROOT / "apps" / "worker" / "src"
    for py_file in sorted(worker_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"


@pytest.mark.unit
def test_energy_worker_plugin_excludes_api_plugin_imports() -> None:
    forbidden = frozenset({"energy_api_plugin", "http_api", "fastapi", "uvicorn", "api"})
    worker_plugin_src = _REPO_ROOT / "solutions" / "energy" / "worker_plugin" / "src"
    for py_file in sorted(worker_plugin_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports API-only modules: {bad}"


@pytest.mark.unit
def test_platform_plugins_excludes_fastapi_imports() -> None:
    forbidden = frozenset({"fastapi", "starlette", "http_api", "uvicorn", "replay", "strace"})
    plugins_src = _REPO_ROOT / "platform" / "plugins" / "src"
    for py_file in sorted(plugins_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad = sorted(_top_level_imports(py_file) & forbidden)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"


@pytest.mark.unit
def test_dockerfiles_wire_http_api_package() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    assert "platform/http_api/pyproject.toml" in api_df
    assert "'http_api'" in api_df
    assert "platform/http_api/pyproject.toml" in runtime_df
    assert "--package http-api" in runtime_df
    assert "'http_api'" in runtime_df
