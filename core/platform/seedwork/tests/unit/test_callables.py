"""Pure zero-mock unit tests for CallableRef validation, parsing, and lazy resolution."""

from __future__ import annotations

import pytest

from seedwork import CallableRef, ErrorCategory, resolve_callable_ref


@pytest.mark.unit
def test_callable_ref_normalizes_whitespace() -> None:
    ref = CallableRef(module_path="  seedwork.ids  ", attribute_name="  generate_id  ")
    assert ref.module_path == "seedwork.ids"
    assert ref.attribute_name == "generate_id"


@pytest.mark.unit
def test_callable_ref_formats_canonical_spec() -> None:
    ref = CallableRef(module_path="seedwork.ids", attribute_name="generate_id")
    assert ref.spec == "seedwork.ids:generate_id"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("module_path", "attribute_name"),
    [
        ("", "fn"),
        ("   ", "fn"),
        (".seedwork", "fn"),
        ("seedwork..ids", "fn"),
        ("seedwork-ids", "fn"),
        ("seedwork.ids", ""),
        ("seedwork.ids", "123invalid"),
        ("seedwork.ids", "a.b"),
        ("for.import", "fn"),
        ("seedwork.ids", "class"),
    ],
)
def test_callable_ref_rejects_malformed_identifiers(
    module_path: str,
    attribute_name: str,
) -> None:
    with pytest.raises(ValueError):
        CallableRef(module_path=module_path, attribute_name=attribute_name)


@pytest.mark.unit
def test_callable_ref_parse_valid_spec_returns_ok() -> None:
    res = CallableRef.parse("seedwork.validation:is_valid_sha256")
    assert res.is_ok
    ref = res.unwrap()
    assert ref.module_path == "seedwork.validation"
    assert ref.attribute_name == "is_valid_sha256"


@pytest.mark.unit
@pytest.mark.parametrize("raw", ["missing_colon", ":only_attr", "only_mod:", "bad-mod:ok"])
def test_callable_ref_parse_rejects_invalid_strings(raw: str) -> None:
    res = CallableRef.parse(raw)
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.VALIDATION
    assert err.code == "INVALID_CALLABLE_REF"


@pytest.mark.unit
def test_resolve_callable_ref_imports_existing_symbol() -> None:
    res = resolve_callable_ref(CallableRef("seedwork.validation", "is_valid_sha256"))
    assert res.is_ok
    target = res.unwrap()
    assert callable(target)


@pytest.mark.unit
def test_resolve_callable_ref_returns_not_found_for_missing_module() -> None:
    res = resolve_callable_ref(CallableRef("nonexistent_integrena_pkg_xyz", "fn"))
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.NOT_FOUND
    assert err.code == "CALLABLE_REF_MODULE_NOT_FOUND"


@pytest.mark.unit
def test_resolve_callable_ref_returns_not_found_for_missing_attribute() -> None:
    res = resolve_callable_ref(CallableRef("seedwork.ids", "does_not_exist_attr"))
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.NOT_FOUND
    assert err.code == "CALLABLE_REF_ATTRIBUTE_NOT_FOUND"


@pytest.mark.unit
def test_resolve_callable_ref_rejects_non_callable_attribute() -> None:
    res = resolve_callable_ref(CallableRef("seedwork.callables", "__all__"))
    assert res.is_err
    err = res.unwrap_err()
    assert err.category is ErrorCategory.VALIDATION
    assert err.code == "CALLABLE_REF_NOT_CALLABLE"
