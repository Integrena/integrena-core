"""Architectural guard tests for repo topology and tach.toml DAG enforcement."""

from __future__ import annotations

import tomllib

import pytest

from ._arch_guard_helpers import (
    _REPO_ROOT,
    _STDLIB_NAMES,
    _extract_tach_import_targets,
    _extract_top_level_imports,
    _file_to_module_name,
    _resolve_tach_owner,
)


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
    models_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "entities" / "models"
    py_files = sorted(models_src.rglob("*.py"))
    assert py_files, f"Expected pure domain model files under {models_src}"
    allowed = _STDLIB_NAMES | {"energy", "seedwork"}
    for py_file in py_files:
        imported = _extract_top_level_imports(py_file)
        violations = sorted(imported - allowed)
        assert not violations, f"{py_file} imports non-stdlib modules: {violations}"
