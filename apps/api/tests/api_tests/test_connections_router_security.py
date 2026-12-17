"""Focused SRP HTTP security tests for Connections router Kafka guards, SSRF allowlist, and discovery."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionTestStatus,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EntityBatchPage,
)
from energy_canonical import ConnectionCategory
from security import SsrfPolicy
from seedwork import DomainError, Result

from ._connection_test_fakes import FakeSecretProvider, InMemoryConnectionRepo
from ._fakes import InMemoryOpsStore, OidcTestHarness


@pytest.mark.unit
def test_connections_router_rejects_plaintext_kafka_create_update() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = InMemoryConnectionRepo()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            allow_http_endpoints=False,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    bad_plain = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-plain",
            "name": "Prod Kafka Plain",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9092",
            "auth_type": "NONE",
        },
    )
    assert bad_plain.status_code == 422
    assert bad_plain.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"

    bad_mech = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-mech",
            "name": "Prod Kafka Bad Mech",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
            "public_config_json": {"sasl_mechanism": "GSSAPI"},
        },
    )
    assert bad_mech.status_code == 422
    assert bad_mech.json()["detail"]["code"] == "INVALID_BROKER_CONFIG"

    good = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "prod-kafka-ok",
            "name": "Prod Kafka TLS",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "broker.utility.example:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
            "public_config_json": {"sasl_mechanism": "SCRAM-SHA-512"},
        },
    )
    assert good.status_code == 201
    conn_id = good.json()["id"]

    bad_patch = client.patch(
        f"/api/v1/connections/{conn_id}",
        headers=op_headers,
        json={"auth_type": "SASL_PLAINTEXT"},
    )
    assert bad_patch.status_code == 422
    assert bad_patch.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"


@pytest.mark.unit
def test_connections_router_kafka_test_persists_preflight_status(tmp_path: Path) -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = InMemoryConnectionRepo()
    secrets = FakeSecretProvider(
        {
            "oauth_ref": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-1",
                }
            )
        }
    )
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            secret_provider=secrets,
            oauth2_token_manager=None,
            allow_http_endpoints=False,
            mtls_dir=tmp_path,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    plain_conn = ConnectionSpec.create(
        slug="legacy-plain-kafka",
        name="Legacy Plain Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    plain_conn = replace(plain_conn, last_test_status=ConnectionTestStatus.HEALTHY)
    conn_repo.connections[plain_conn.id] = plain_conn

    resp_plain = client.post(f"/api/v1/connections/{plain_conn.id}/test", headers=op_headers)
    assert resp_plain.status_code == 422
    assert resp_plain.json()["detail"]["code"] == "PLAINTEXT_BROKER_FORBIDDEN"
    assert conn_repo.connections[plain_conn.id].last_test_status is ConnectionTestStatus.UNREACHABLE

    mtls_conn = ConnectionSpec.create(
        slug="missing-cert-kafka",
        name="Missing Cert Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="missing/client.crt",
    ).unwrap()
    conn_repo.connections[mtls_conn.id] = mtls_conn

    resp_mtls = client.post(f"/api/v1/connections/{mtls_conn.id}/test", headers=op_headers)
    assert resp_mtls.status_code == 503
    assert resp_mtls.json()["detail"]["code"] == "MTLS_BUNDLE_UNAVAILABLE"
    assert conn_repo.connections[mtls_conn.id].last_test_status is ConnectionTestStatus.CERT_ERROR

    oauth_conn = ConnectionSpec.create(
        slug="oauth-no-mgr-kafka",
        name="OAuth Kafka",
        category=ConnectionCategory.HES,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_ref",
        public_config_json={"sasl_mechanism": "OAUTHBEARER"},
    ).unwrap()
    conn_repo.connections[oauth_conn.id] = oauth_conn

    resp_oauth = client.post(f"/api/v1/connections/{oauth_conn.id}/test", headers=op_headers)
    assert resp_oauth.status_code == 503
    assert resp_oauth.json()["detail"]["code"] == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"
    assert conn_repo.connections[oauth_conn.id].last_test_status is ConnectionTestStatus.UNREACHABLE


@pytest.mark.unit
def test_connections_router_discover_unmapped_entity_rejected_on_save() -> None:
    class _UnmappedDiscovery:
        async def test_connection(
            self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
        ) -> Result[str, DomainError]:
            _ = (endpoint_url, headers)
            return Result.ok("HTTP 200 OK")

        async def discover_entities(
            self,
            endpoint_url: str,
            *,
            vendor: str,
            headers: Mapping[str, str] | None = None,
        ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]:
            _ = (endpoint_url, vendor, headers)
            return Result.ok(
                (
                    DiscoveredEntitySchema(
                        name="CustomWidgets",
                        canonical_entity_type=None,
                        primary_key="widget_id",
                        fields=(DiscoveredEntityField("widget_id", "string", False),),
                    ),
                )
            )

        async def fetch_entity_batch(
            self,
            endpoint_url: str,
            *,
            entity_name: str,
            cursor: str | None = None,
            since_utc: str | None = None,
            limit: int = 1000,
            headers: Mapping[str, str] | None = None,
        ) -> Result[EntityBatchPage, DomainError]:
            _ = (endpoint_url, entity_name, cursor, since_utc, limit, headers)
            return Result.ok(
                EntityBatchPage(entity_name="CustomWidgets", records=(), next_cursor=None)
            )

    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = InMemoryConnectionRepo()
    rest_conn = ConnectionSpec.create(
        slug="generic-erp",
        name="Generic ERP",
        category=ConnectionCategory.ERP,
        vendor="generic_rest",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://erp.utility.example/api",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    conn_repo.connections[rest_conn.id] = rest_conn

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            discovery_connector=_UnmappedDiscovery(),
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    disc = client.post(f"/api/v1/connections/{rest_conn.id}/discover", headers=op_headers)
    assert disc.status_code == 200
    assert disc.json()["items"][0]["canonical_entity_type"] is None

    save_bad = client.put(
        f"/api/v1/connections/{rest_conn.id}/entities",
        headers=op_headers,
        json={
            "entities": [
                {
                    "source_entity_name": "CustomWidgets",
                    "canonical_entity_type": None,
                    "sync_mode": "MANUAL",
                }
            ]
        },
    )
    assert save_bad.status_code == 422
    assert save_bad.json()["detail"]["code"] == "UNSUPPORTED_ENTITY"


@pytest.mark.unit
def test_connections_router_enforces_ssrf_policy_allowed_hosts() -> None:
    oidc = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    conn_repo = InMemoryConnectionRepo()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            ops_store=ops_store,
            connection_repo=conn_repo,
            allow_http_endpoints=False,
            ssrf_policy=SsrfPolicy.from_cell_config(
                allow_http=False,
                allow_loopback=False,
                allow_private_ips=True,
                allowed_hosts=("allowed.utility.internal",),
            ),
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    denied = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "blocked-host",
            "name": "Blocked Host",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "other.utility.internal:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
        },
    )
    assert denied.status_code == 422
    assert denied.json()["detail"]["code"] == "SSRF_BLOCKED"

    allowed = client.post(
        "/api/v1/connections",
        headers=op_headers,
        json={
            "slug": "allowed-host",
            "name": "Allowed Host",
            "category": "HES",
            "vendor": "itron",
            "protocol": "KAFKA",
            "endpoint_url": "allowed.utility.internal:9093",
            "auth_type": "SASL_SSL",
            "secret_ref": "kafka_secret",
        },
    )
    assert allowed.status_code == 201
