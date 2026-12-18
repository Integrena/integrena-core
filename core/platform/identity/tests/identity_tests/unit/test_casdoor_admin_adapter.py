"""Unit tests for SSRF-hardened CasdoorAdminAdapter using httpx.MockTransport."""

from __future__ import annotations

import json

import httpx
import pytest

from identity.adapters import CasdoorAdminAdapter, CasdoorAdminOptions
from identity.domain import DEFAULT_GLOBAL_ORGANIZATION, EnterpriseSsoConfig, SsoProviderKind


def _make_options() -> CasdoorAdminOptions:
    return CasdoorAdminOptions(
        admin_endpoint="http://casdoor.internal:8000",
        public_issuer_url="https://auth.integrena.com/",
        client_id="cid",
        client_secret="csec",
        allow_http=True,
        allow_private_ips=True,
    )


@pytest.mark.unit
async def test_casdoor_create_user_uses_public_issuer() -> None:
    calls: list[tuple[str, str, dict[str, object] | None]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body: dict[str, object] | None = (
            json.loads(request.content.decode("utf-8")) if request.content else None
        )
        calls.append((request.method, request.url.path, body))
        if request.url.path == "/api/get-user" and len(calls) == 1:
            return httpx.Response(200, json={"status": "ok", "data": None})
        if request.url.path == "/api/add-user":
            return httpx.Response(200, json={"status": "ok", "data": "integrena-global/alice"})
        if request.url.path == "/api/get-user":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "data": {"id": "uid-123", "name": "alice", "email": "alice@a.com"},
                },
            )
        return httpx.Response(404, json={"status": "error", "msg": "unexpected"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = CasdoorAdminAdapter(options=_make_options(), http_client=client)
    try:
        res = await adapter.create_user(realm="", email="Alice@A.com", display_name="Alice")
        assert res.is_ok
        ref = res.unwrap()
        assert ref.idp_issuer == "https://auth.integrena.com"
        assert ref.idp_subject == "uid-123"
        assert ref.idp_realm_name == DEFAULT_GLOBAL_ORGANIZATION
        assert ref.created is True
        add_payload = calls[1][2]
        assert add_payload is not None and add_payload["owner"] == "integrena-global"
    finally:
        await client.aclose()


@pytest.mark.unit
async def test_casdoor_update_suspend_delete_enterprise_realm() -> None:
    updated_docs: list[dict[str, object]] = []
    paths: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        body: dict[str, object] | None = (
            json.loads(request.content.decode("utf-8")) if request.content else None
        )
        if request.url.path == "/api/get-user":
            return httpx.Response(
                200,
                json={"status": "ok", "data": {"id": "uid-9", "name": "bob", "owner": "org_acme"}},
            )
        if request.url.path in ("/api/update-user", "/api/delete-user") and body is not None:
            updated_docs.append(body)
            return httpx.Response(200, json={"status": "ok"})
        if request.url.path in ("/api/get-organization", "/api/get-provider"):
            return httpx.Response(200, json={"status": "ok", "data": None})
        if request.url.path in ("/api/add-organization", "/api/add-provider"):
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(500, json={"status": "error", "msg": "fail"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = CasdoorAdminAdapter(options=_make_options(), http_client=client)
    try:
        assert (
            await adapter.update_user(
                realm="org_acme", external_subject="uid-9", display_name="Bob New"
            )
        ).is_ok
        assert updated_docs[-1]["displayName"] == "Bob New"

        assert (
            await adapter.set_user_active(realm="org_acme", external_subject="uid-9", active=False)
        ).is_ok
        assert updated_docs[-1]["isForbidden"] is True

        assert (await adapter.delete_user(realm="org_acme", external_subject="uid-9")).is_ok

        realm_res = await adapter.provision_dedicated_enterprise_realm(
            slug="Acme-Corp",
            display_name="Acme Corp",
            sso_config=EnterpriseSsoConfig(
                protocol=SsoProviderKind.OIDC,
                issuer_url="https://login.acme.test",
                client_id="cid-acme",
            ),
        )
        assert realm_res.is_ok
        assert realm_res.unwrap().realm_name == "org_acme_corp"
        assert realm_res.unwrap().idp_issuer == "https://auth.integrena.com"
        assert "/api/add-provider" in paths
    finally:
        await client.aclose()


@pytest.mark.unit
async def test_casdoor_handles_http_errors_ssrf_blocks() -> None:
    def _error_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/get-organization":
            return httpx.Response(200, json={"status": "ok", "data": None})
        if request.url.path == "/api/add-organization":
            return httpx.Response(503, text="upstream down")
        if request.url.path == "/api/get-user":
            return httpx.Response(200, json={"status": "ok", "data": None})
        return httpx.Response(
            200, json={"status": "error", "msg": "Authorization: Bearer secret123"}
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(_error_handler))
    adapter = CasdoorAdminAdapter(options=_make_options(), http_client=client)
    try:
        err_http = await adapter.provision_dedicated_enterprise_realm(
            slug="err", display_name="Err"
        )
        assert err_http.is_err
        assert err_http.unwrap_err().code == "CASDOOR_HTTP_ERROR"

        err_api = await adapter.create_user(
            realm="integrena-global", email="x@y.com", display_name="X"
        )
        assert err_api.is_err
        assert err_api.unwrap_err().code == "CASDOOR_API_ERROR"
    finally:
        await client.aclose()

    strict_adapter = CasdoorAdminAdapter(
        options=CasdoorAdminOptions(
            admin_endpoint="http://169.254.169.254",
            public_issuer_url="https://auth.integrena.com",
            client_id="cid",
            client_secret="csec",
        )
    )
    try:
        ssrf_res = await strict_adapter.create_user(
            realm="integrena-global", email="x@y.com", display_name="X"
        )
        assert ssrf_res.is_err
        assert ssrf_res.unwrap_err().code == "SSRF_BLOCKED"
    finally:
        await strict_adapter.close()


@pytest.mark.unit
async def test_casdoor_existing_user_collision_invalid_json_timeout() -> None:
    def _existing_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/get-user":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "data": {"id": "uid-existing", "name": "ada", "email": "ada@a.com"},
                },
            )
        if request.url.path == "/api/get-organization":
            return httpx.Response(200, text="not-json{{{")
        raise httpx.ConnectTimeout("timed out")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_existing_handler))
    adapter = CasdoorAdminAdapter(options=_make_options(), http_client=client)
    try:
        existing = await adapter.create_user(realm="org_a", email="ada@a.com", display_name="Ada")
        assert existing.is_ok
        assert existing.unwrap().created is False
        assert existing.unwrap().idp_subject == "uid-existing"

        collision = await adapter.create_user(
            realm="org_a", email="imposter@a.com", display_name="Imp"
        )
        assert collision.is_err
        assert collision.unwrap_err().code == "CASDOOR_USERNAME_COLLISION"

        bad_json = await adapter.provision_dedicated_enterprise_realm(
            slug="bad", display_name="Bad"
        )
        assert bad_json.is_err
        assert bad_json.unwrap_err().code == "CASDOOR_INVALID_JSON"

        timeout_res = await adapter.delete_user(realm="org_a", external_subject="uid-existing")
        assert timeout_res.is_err
        assert timeout_res.unwrap_err().code == "CASDOOR_TIMEOUT"
    finally:
        await client.aclose()


@pytest.mark.unit
async def test_casdoor_provider_replay_completes_on_existing_org() -> None:
    paths: list[str] = []
    seen_ids: list[str] = []

    def _replay_handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if "id" in request.url.params:
            seen_ids.append(request.url.params["id"])
        if request.url.path == "/api/get-organization":
            return httpx.Response(200, json={"status": "ok", "data": {"name": "org_acme"}})
        if request.url.path == "/api/get-provider":
            return httpx.Response(200, json={"status": "ok", "data": None})
        if request.url.path == "/api/add-provider":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(500, json={"status": "error"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(_replay_handler))
    adapter = CasdoorAdminAdapter(options=_make_options(), http_client=client)
    try:
        res = await adapter.provision_dedicated_enterprise_realm(
            slug="acme",
            display_name="Acme",
            sso_config=EnterpriseSsoConfig(
                protocol=SsoProviderKind.OIDC,
                issuer_url="https://login.acme.test",
                client_id="cid-1",
            ),
        )
        assert res.is_ok
        assert "/api/add-organization" not in paths
        assert "/api/add-provider" in paths
        assert seen_ids == ["admin/org_acme", "org_acme/sso_org_acme"]
    finally:
        await client.aclose()
