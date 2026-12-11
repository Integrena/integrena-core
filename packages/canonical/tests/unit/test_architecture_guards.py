"""Automated architectural guard tests enforcing purity, cloud-agnosticism, and observability laws."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[4]
_FORBIDDEN_CLOUD_SDK_PREFIXES: tuple[str, ...] = (
    "boto3",
    "botocore",
    "azure",
    "google.cloud",
    "google.auth",
    "google.api_core",
)
_FORBIDDEN_OBSERVABILITY_IMPORTS: frozenset[str] = frozenset({"logging"})
_FORBIDDEN_AMI_CONNECTOR_DEPS: frozenset[str] = frozenset(
    {
        "obstore",
        "pyiceberg",
        "duckdb",
        "lxml",
        "httpx",
        "zstandard",
        "sqlalchemy",
        "asyncpg",
        "connectors",
        "database",
        "energy_store",
        "secret_store",
    }
)
_STDLIB_NAMES: frozenset[str] = frozenset(sys.stdlib_module_names) | {"__future__"}


def _iter_src_python_files() -> list[Path]:
    files: list[Path] = []
    for base in (
        _REPO_ROOT / "platform",
        _REPO_ROOT / "packages",
        _REPO_ROOT / "solutions",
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


def _extract_imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    return imported


def _extract_top_level_imports(py_file: Path) -> set[str]:
    return {mod.split(".")[0] for mod in _extract_imported_modules(py_file)}


def _matches_forbidden_prefix(module_name: str, prefixes: tuple[str, ...]) -> bool:
    return any(module_name == prefix or module_name.startswith(f"{prefix}.") for prefix in prefixes)


@pytest.mark.unit
def test_seedwork_package_has_zero_external_or_domain_imports() -> None:
    seedwork_src = _REPO_ROOT / "platform" / "seedwork" / "src"
    py_files = sorted(seedwork_src.rglob("*.py"))
    assert py_files, f"Expected seedwork source files under {seedwork_src}"
    allowed = _STDLIB_NAMES | {"seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


@pytest.mark.unit
def test_canonical_package_has_zero_third_party_imports() -> None:
    canonical_src = _REPO_ROOT / "packages" / "canonical" / "src"
    py_files = sorted(canonical_src.rglob("*.py"))
    assert py_files, f"Expected canonical source files under {canonical_src}"
    allowed = _STDLIB_NAMES | {"canonical", "seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"


_FORBIDDEN_PLATFORM_DOMAIN_DEPS: frozenset[str] = frozenset(
    {"canonical", "energy_store", "ami", "connectors", "energy", "api", "simulators"}
)


@pytest.mark.unit
def test_all_platform_packages_are_strictly_domain_agnostic() -> None:
    platform_root = _REPO_ROOT / "platform"
    platform_pkgs = sorted(
        p.name for p in platform_root.iterdir() if p.is_dir() and (p / "src").is_dir()
    )
    assert "database" in platform_pkgs
    assert len(platform_pkgs) >= 11
    for pkg in platform_pkgs:
        pkg_src = platform_root / pkg / "src"
        py_files = sorted(pkg_src.rglob("*.py"))
        assert py_files, f"Expected platform source files under {pkg_src}"
        for py_file in py_files:
            imported = _extract_top_level_imports(py_file)
            violations = sorted(imported & _FORBIDDEN_PLATFORM_DOMAIN_DEPS)
            assert not violations, (
                f"Domain-agnostic platform package '{pkg}' ({py_file}) "
                f"must not import domain/vertical packages: {violations}"
            )


@pytest.mark.unit
def test_platform_database_defines_zero_orm_tables() -> None:
    db_src = _REPO_ROOT / "platform" / "database" / "src"
    py_files = sorted(db_src.rglob("*.py"))
    assert py_files
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "__tablename__":
                        raise AssertionError(
                            f"platform/database ({py_file}) must not define ORM tables (__tablename__)."
                        )
            elif (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and node.target.id == "__tablename__"
            ) or (isinstance(node, ast.FunctionDef) and node.name == "__tablename__"):
                raise AssertionError(
                    f"platform/database ({py_file}) must not define ORM tables (__tablename__)."
                )


@pytest.mark.unit
def test_platform_hexagonal_domains_are_pure_zero_io() -> None:
    for pkg in ("strace", "replay", "authz", "pubsub", "notification"):
        pkg_root = _REPO_ROOT / "platform" / pkg / "src" / pkg
        domain_dir = pkg_root / "domain"
        domain_file = pkg_root / "domain.py"
        if domain_dir.is_dir():
            py_files = sorted(domain_dir.rglob("*.py"))
        elif domain_file.is_file():
            py_files = [domain_file]
        else:
            py_files = []
        assert py_files, f"Expected domain source files under {domain_dir} or {domain_file}"
        allowed = _STDLIB_NAMES | {"seedwork", pkg}
        for py_file in py_files:
            imported = _extract_top_level_imports(py_file)
            violations = sorted(imported - allowed)
            assert not violations, (
                f"Platform hexagonal domain '{pkg}.domain' ({py_file}) "
                f"must remain pure (zero I/O/ORM): {violations}"
            )


@pytest.mark.unit
def test_temporal_default_passthrough_includes_seedwork_not_canonical() -> None:
    runtime_file = _REPO_ROOT / "platform" / "temporal" / "src" / "temporal" / "runtime.py"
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
    for forbidden in (
        "temporal",
        "temporal.discovery",
        "temporal.runtime",
        "temporal.replayer",
        "temporal.schedules",
    ):
        assert forbidden not in passthrough_values


@pytest.mark.unit
def test_ami_engine_remains_source_sink_agnostic() -> None:
    ami_src = _REPO_ROOT / "packages" / "ami" / "src"
    py_files = sorted(ami_src.rglob("*.py"))
    assert py_files, f"Expected AMI source files under {ami_src}"
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported & _FORBIDDEN_AMI_CONNECTOR_DEPS)
        assert not violations, f"{py_file} violates Option B engine purity: {violations}"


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
        _REPO_ROOT / "platform" / "config" / "src" / "config" / "settings.py"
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
