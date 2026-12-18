"""Architectural guard tests for runtime container split, authz neutrality, and Dockerfiles."""

from __future__ import annotations

import pytest

from ._arch_guard_helpers import (
    _REPO_ROOT,
    _discover_solution_packages,
    _extract_imported_modules,
    _extract_top_level_imports,
)


@pytest.mark.unit
def test_platform_runtime_enforces_container_isolation() -> None:
    solution_pkgs = _discover_solution_packages()
    forbidden_all = solution_pkgs | {"pubsub", "olap", "confluent_kafka", "worker", "simulators"}
    runtime_src = _REPO_ROOT / "core" / "platform" / "runtime" / "src" / "runtime"
    for py_file in sorted(runtime_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        bad = sorted(imported & forbidden_all)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"

    forbidden_root = {"fastapi", "http_api", "uvicorn", "alembic", "sftp", "database"}
    for root_file in ("__init__.py", "loader.py", "manifest.py", "catalog.py"):
        imported = _extract_top_level_imports(runtime_src / root_file)
        bad_root = sorted(imported & forbidden_root)
        assert not bad_root, f"runtime/{root_file} must stay container-neutral (found: {bad_root})"

    api_mod_imports = _extract_imported_modules(runtime_src / "api.py")
    forbidden_api_prefixes = ("runtime.worker", "runtime.migrate", "temporal.runtime", "database")
    bad_api_mods = sorted(
        m
        for m in api_mod_imports
        if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_api_prefixes)
    )
    assert not bad_api_mods, f"runtime/api.py imports worker/migrator modules: {bad_api_mods}"

    worker_mod_imports = _extract_imported_modules(runtime_src / "worker.py")
    forbidden_worker_prefixes = ("runtime.api", "http_api", "fastapi", "uvicorn")
    bad_worker_mods = sorted(
        m
        for m in worker_mod_imports
        if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_worker_prefixes)
    )
    assert not bad_worker_mods, f"runtime/worker.py imports API-only modules: {bad_worker_mods}"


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
            "worker",
            "pubsub",
            "sftp",
            "olap",
            "polars",
            "duckdb",
            "pyiceberg",
            "confluent_kafka",
            "alembic",
            "simulators",
        }
    )
    forbidden_prefixes = (
        "runtime.worker",
        "runtime.migrate",
        "energy.workflows",
        "energy.normalizers",
        "energy.logic.vee.sinks",
        "energy.logic.vee.pipeline",
    )
    api_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "api"
    for py_file in sorted(api_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad_top = sorted(_extract_top_level_imports(py_file) & forbidden_top)
        assert not bad_top, (
            f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad_top}"
        )
        full_imports = _extract_imported_modules(py_file)
        bad_sub = sorted(
            m
            for m in full_imports
            if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_prefixes)
        )
        assert not bad_sub, (
            f"{py_file.relative_to(_REPO_ROOT)} imports worker-only modules: {bad_sub}"
        )


@pytest.mark.unit
def test_dockerfiles_enforce_runtime_container_isolation() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    for expected in (
        "--package api --package energy --package connectors --extra api",
        "'runtime'",
        "'energy'",
        "'polars'",
        "'duckdb'",
        "'pyiceberg'",
        "'runtime.worker'",
        "/app/core/platform/ui",
        "/app/core/platform/pubsub",
        "/app/core/platform/sftp",
        "/app/core/platform/olap",
        "/app/core/services/worker",
        "/app/core/services/web",
        "/app/core/control-plane",
        "/app/apps",
        "'sharding'",
        "'control_plane'",
        "'sample_saas'",
        "integrena.modules",
        "INTEGRENA_ENABLED_MODULES",
        "import api.main",
    ):
        assert expected in api_df, f"Dockerfile.api missing isolation guard token: {expected}"

    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    for expected in (
        "--package runtime",
        "--package connectors",
        "--package energy",
        "--package worker",
        "--extra worker",
        "--extra migrations",
        "'fastapi'",
        "'uvicorn'",
        "'http_api'",
        "'api'",
        "'energy.api'",
        "/app/core/services/api",
        "/app/core/platform/http_api",
        "/app/core/platform/ui",
        "/app/core/services/web",
        "/app/core/control-plane",
        "/app/apps",
        "'sharding'",
        "'control_plane'",
        "'sample_saas'",
        "integrena.modules",
    ):
        assert expected in runtime_df, f"Dockerfile.runtime missing token: {expected}"
    assert "--package api" not in runtime_df
    assert "--package http-api" not in runtime_df


@pytest.mark.unit
def test_platform_database_sharding_sandbox_boundaries() -> None:
    database_src = _REPO_ROOT / "core" / "platform" / "database" / "src" / "database"
    for py_file in sorted(database_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        assert "sharding" not in imported, (
            f"{py_file.relative_to(_REPO_ROOT)} must stay tenancy-agnostic (imports sharding)"
        )

    sandbox_file = (
        _REPO_ROOT / "core" / "platform" / "sharding" / "src" / "sharding" / "temporal_sandbox.py"
    )
    forbidden_sandbox_top = frozenset({"sqlalchemy", "asyncpg", "obstore", "httpx", "fastapi"})
    bad_top = sorted(_extract_top_level_imports(sandbox_file) & forbidden_sandbox_top)
    assert not bad_top, f"temporal_sandbox.py imports non-deterministic modules: {bad_top}"
    for imp in _extract_imported_modules(sandbox_file):
        assert not imp.startswith("sharding.adapters"), (
            f"temporal_sandbox.py must stay 100% pure (found '{imp}')"
        )
