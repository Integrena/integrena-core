"""Architectural guard tests for Layer-1 platform purity and infrastructure boundaries."""

from __future__ import annotations

import ast

import pytest

from ._arch_guard_helpers import (
    _ALLOWED_AMI_STORAGE_MODULES,
    _ALLOWED_AMI_TOP_LEVEL_IMPORTS,
    _FORBIDDEN_API_TOP_LEVEL_IMPORTS,
    _FORBIDDEN_CLOUD_SDK_PREFIXES,
    _FORBIDDEN_CONNECTORS_TOP_LEVEL_IMPORTS,
    _FORBIDDEN_OBSERVABILITY_IMPORTS,
    _REPO_ROOT,
    _STDLIB_NAMES,
    _discover_solution_packages,
    _extract_imported_modules,
    _extract_top_level_imports,
    _iter_src_python_files,
    _matches_forbidden_prefix,
)


@pytest.mark.unit
def test_all_platform_packages_are_strictly_domain_agnostic() -> None:
    solution_pkgs = _discover_solution_packages()
    assert "energy" in solution_pkgs
    forbidden = solution_pkgs | {"api", "worker", "simulators", "control_plane", "sample_saas"}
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
def test_apps_api_enforces_worker_isolation() -> None:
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
        "identity",
        "sharding",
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
    vee_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "logic" / "vee"
    py_files = sorted(vee_src.rglob("*.py"))
    assert py_files, f"Expected VEE engine source files under {vee_src}"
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
        assert not violations, f"{py_file} violates energy.logic.vee allowlist purity: {violations}"


@pytest.mark.unit
def test_energy_connectors_forbids_web_orm_workflow_frameworks() -> None:
    conn_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "workflows" / "gateways"
    py_files = sorted(conn_src.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_CONNECTORS_TOP_LEVEL_IMPORTS)
        assert not violations, (
            f"energy.workflows.gateways ({py_file}) imports forbidden modules: {violations}"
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
