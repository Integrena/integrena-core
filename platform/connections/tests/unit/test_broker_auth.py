"""Unit tests for fail-closed resolve_broker_connection_auth in platform/connections."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    resolve_broker_connection_auth,
)
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class _DictSecretStore:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if secret_ref not in self._secrets:
            return Result.fail(NotFoundError(code="SECRET_NOT_FOUND", message="missing"))
        return Result.ok(self._secrets[secret_ref])


@pytest.mark.unit
def test_resolve_broker_auth_forbids_plaintext_none_outside_local() -> None:
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.NONE,
        secret_ref=None,
        secret_provider=None,
        allow_plaintext_brokers=False,
    )
    assert res.is_err
    assert res.unwrap_err().code == "PLAINTEXT_BROKER_FORBIDDEN"

    ok = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.NONE,
        secret_ref=None,
        secret_provider=None,
        allow_plaintext_brokers=True,
    )
    assert ok.is_ok
    assert ok.unwrap().auth_type is ConnectionAuthType.NONE


@pytest.mark.unit
def test_resolve_broker_auth_forbids_sasl_plaintext_outside_local() -> None:
    store = _DictSecretStore({"kafka_creds": "svc:pass"})
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.SASL_PLAINTEXT,
        secret_ref="kafka_creds",
        secret_provider=store,
        allow_plaintext_brokers=False,
    )
    assert res.is_err
    assert res.unwrap_err().code == "PLAINTEXT_BROKER_FORBIDDEN"

    ok = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.SASL_PLAINTEXT,
        secret_ref="kafka_creds",
        secret_provider=store,
        allow_plaintext_brokers=True,
    )
    assert ok.is_ok
    resolved = ok.unwrap()
    assert resolved.sasl_mechanism == "PLAIN"
    assert resolved.username == "svc"
    assert resolved.password == "pass"


@pytest.mark.unit
@pytest.mark.parametrize(
    "http_auth",
    [
        ConnectionAuthType.BASIC,
        ConnectionAuthType.API_KEY,
        ConnectionAuthType.BEARER_TOKEN,
        ConnectionAuthType.HMAC,
        ConnectionAuthType.OAUTH2_CC,
    ],
)
def test_resolve_broker_auth_rejects_http_only_auth_types(http_auth: ConnectionAuthType) -> None:
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=http_auth,
        secret_ref="any_ref",
        secret_provider=_DictSecretStore({"any_ref": "val"}),
        allow_plaintext_brokers=True,
    )
    assert res.is_err
    assert res.unwrap_err().code == "UNSUPPORTED_BROKER_AUTH_TYPE"


@pytest.mark.unit
def test_resolve_broker_auth_parses_sasl_ssl_json_with_trusted_ca(tmp_path: Path) -> None:
    (tmp_path / "ca.crt").write_text("CA-PEM", encoding="utf-8")
    store = _DictSecretStore(
        {
            "partner_kafka": json.dumps(
                {
                    "username": "partner_user",
                    "password": "partner_secret_password",
                    "mechanism": "SCRAM-SHA-512",
                }
            )
        }
    )
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_partner",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="partner_kafka",
        secret_provider=store,
        mtls_dir=tmp_path,
        allow_plaintext_brokers=False,
    )
    assert res.is_ok
    resolved = res.unwrap()
    assert resolved.sasl_mechanism == "SCRAM-SHA-512"
    assert resolved.username == "partner_user"
    assert resolved.password == "partner_secret_password"
    assert resolved.ca_file == str((tmp_path / "ca.crt").resolve())
    assert resolved.auth_fingerprint is not None
    assert "partner_secret_password" not in repr(resolved)


@pytest.mark.unit
def test_resolve_broker_auth_rejects_mechanism_mismatch() -> None:
    store = _DictSecretStore(
        {
            "mismatch": json.dumps(
                {"username": "u", "password": "p", "mechanism": "SCRAM-SHA-256"}
            ),
        }
    )
    mismatch = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="mismatch",
        secret_provider=store,
        public_config_json={"sasl_mechanism": "SCRAM-SHA-512"},
    )
    assert mismatch.is_err
    assert mismatch.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
def test_resolve_broker_auth_rejects_control_characters() -> None:
    store = _DictSecretStore({"ctrl": "user\r\n:pass"})
    ctrl = resolve_broker_connection_auth(
        connection_id="ig_conn_1",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="ctrl",
        secret_provider=store,
    )
    assert ctrl.is_err
    assert ctrl.unwrap_err().code == "INVALID_BROKER_SECRET"


@pytest.mark.unit
def test_resolve_broker_auth_parses_oauthbearer_with_rotation_fingerprint() -> None:
    store = _DictSecretStore(
        {
            "oauth_v1": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-v1",
                }
            ),
            "oauth_v2": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-v2",
                }
            ),
        }
    )
    r1 = resolve_broker_connection_auth(
        connection_id="ig_conn_oauth",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_v1",
        secret_provider=store,
    ).unwrap()
    r2 = resolve_broker_connection_auth(
        connection_id="ig_conn_oauth",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_v2",
        secret_provider=store,
    ).unwrap()
    assert r1.sasl_mechanism == "OAUTHBEARER"
    assert r1.oauth2_config is not None
    assert r1.auth_fingerprint is not None
    assert r1.auth_fingerprint != r2.auth_fingerprint


@pytest.mark.unit
def test_resolve_broker_auth_jails_mtls_paths_inside_mtls_dir(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    sub = mtls_root / "partner-a"
    sub.mkdir(parents=True)
    (sub / "client.crt").write_text("CERT", encoding="utf-8")
    (sub / "client.key").write_text("KEY", encoding="utf-8")
    outside = tmp_path / "outside.key"
    outside.write_text("SECRET", encoding="utf-8")

    ok = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="partner-a",
    )
    assert ok.is_ok
    resolved_ok = ok.unwrap()
    assert resolved_ok.cert_file == str(mtls_root.resolve() / "partner-a" / "client.crt")
    assert resolved_ok.auth_fingerprint is not None

    traversal = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="../outside",
    )
    assert traversal.is_err
    assert traversal.unwrap_err().code == "INVALID_BROKER_CONFIG"

    sym_dir = mtls_root / "sym-escape"
    sym_dir.mkdir()
    (sym_dir / "client.crt").write_text("CERT", encoding="utf-8")
    (sym_dir / "client.key").symlink_to(outside)
    symlink_escape = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="sym-escape",
    )
    assert symlink_escape.is_err
    assert symlink_escape.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
def test_resolve_broker_auth_accepts_pem_file_mtls_cert_path(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    sub = mtls_root / "partner-b"
    sub.mkdir(parents=True)
    (sub / "device.crt").write_text("CERT-V1", encoding="utf-8")
    (sub / "device.key").write_text("KEY-V1", encoding="utf-8")
    (mtls_root / "ca.crt").write_text("CA", encoding="utf-8")

    res_v1 = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls_file",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="partner-b/device.crt",
    )
    assert res_v1.is_ok
    resolved_v1 = res_v1.unwrap()
    root_resolved = mtls_root.resolve()
    assert resolved_v1.cert_file == str(root_resolved / "partner-b" / "device.crt")
    assert resolved_v1.key_file == str(root_resolved / "partner-b" / "device.key")
    assert resolved_v1.ca_file == str(root_resolved / "ca.crt")
    assert resolved_v1.auth_fingerprint is not None

    # In-place cert rotation rotates auth_fingerprint while preserving stable K8s paths
    (sub / "device.crt").write_text("CERT-V2", encoding="utf-8")
    resolved_v2 = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls_file",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="partner-b/device.crt",
    ).unwrap()
    assert resolved_v2.cert_file == resolved_v1.cert_file
    assert resolved_v2.auth_fingerprint != resolved_v1.auth_fingerprint


@pytest.mark.unit
def test_resolve_broker_auth_rejects_key_file_self_pairing(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    (mtls_root / "client.key").write_text("KEY", encoding="utf-8")

    res = resolve_broker_connection_auth(
        connection_id="ig_conn_key_self",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="client.key",
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
def test_resolve_broker_auth_fails_closed_on_broken_ca_symlink(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    (mtls_root / "client.crt").write_text("CERT", encoding="utf-8")
    (mtls_root / "client.key").write_text("KEY", encoding="utf-8")
    (mtls_root / "ca.crt").symlink_to(mtls_root / "missing-ca.crt")

    res = resolve_broker_connection_auth(
        connection_id="ig_conn_broken_ca",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="client.crt",
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"


@pytest.mark.unit
def test_resolve_broker_auth_rejects_invalid_cert_path_segments(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    for bad_rel in ("./client.crt", "partner//client.crt"):
        res = resolve_broker_connection_auth(
            connection_id="ig_conn_seg",
            auth_type=ConnectionAuthType.MTLS,
            secret_ref=None,
            secret_provider=None,
            mtls_dir=mtls_root,
            mtls_cert_path=bad_rel,
        )
        assert res.is_err
        assert res.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
def test_resolve_broker_auth_rejects_escaping_ca_symlink(tmp_path: Path) -> None:
    mtls_root = tmp_path / "mtls"
    mtls_root.mkdir()
    outside_ca = tmp_path / "outside-ca.crt"
    outside_ca.write_text("OUTSIDE-CA", encoding="utf-8")
    (mtls_root / "client.crt").write_text("CERT", encoding="utf-8")
    (mtls_root / "client.key").write_text("KEY", encoding="utf-8")
    (mtls_root / "ca.crt").symlink_to(outside_ca)

    mtls_res = resolve_broker_connection_auth(
        connection_id="ig_conn_mtls_ca",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=mtls_root,
        mtls_cert_path="client.crt",
    )
    assert mtls_res.is_err
    assert mtls_res.unwrap_err().code == "INVALID_BROKER_CONFIG"

    sasl_res = resolve_broker_connection_auth(
        connection_id="ig_conn_sasl_ca",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="k",
        secret_provider=_DictSecretStore({"k": "svc:pw"}),
        mtls_dir=mtls_root,
    )
    assert sasl_res.is_err
    assert sasl_res.unwrap_err().code == "INVALID_BROKER_CONFIG"


@pytest.mark.unit
def test_resolve_broker_auth_requires_mtls_dir_for_mtls() -> None:
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_no_dir",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_dir=None,
        mtls_cert_path="client.crt",
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"


@pytest.mark.unit
def test_resolve_broker_auth_rejects_non_json_oauthbearer_secret() -> None:
    res = resolve_broker_connection_auth(
        connection_id="ig_conn_oauth_bad",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="raw_token",
        secret_provider=_DictSecretStore({"raw_token": "not-json"}),
        public_config_json={"sasl_mechanism": "OAUTHBEARER"},
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_BROKER_SECRET"


@pytest.mark.unit
def test_resolve_broker_auth_oauth_fingerprint_includes_grant_type_buffer() -> None:
    store = _DictSecretStore(
        {
            "oauth_a": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-1",
                    "proactive_buffer_seconds": 60,
                }
            ),
            "oauth_b": json.dumps(
                {
                    "mechanism": "OAUTHBEARER",
                    "token_url": "https://idp.example.com/oauth/token",
                    "client_id": "cli-1",
                    "client_secret": "sec-1",
                    "proactive_buffer_seconds": 120,
                }
            ),
        }
    )
    r_a = resolve_broker_connection_auth(
        connection_id="ig_conn_oauth",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_a",
        secret_provider=store,
    ).unwrap()
    r_b = resolve_broker_connection_auth(
        connection_id="ig_conn_oauth",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_b",
        secret_provider=store,
    ).unwrap()
    assert r_a.auth_fingerprint != r_b.auth_fingerprint


@pytest.mark.unit
def test_connection_spec_enforces_protocol_auth_compatibility() -> None:
    bad_kafka = ConnectionSpec.create(
        slug="bad-kafka",
        name="Bad Kafka",
        category="PARTNER_API",
        vendor="acme_erp",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.partner.example:9093",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="ref",
    )
    assert bad_kafka.is_err
    assert isinstance(bad_kafka.unwrap_err(), ValidationError)
    assert bad_kafka.unwrap_err().code == "UNSUPPORTED_BROKER_AUTH_TYPE"

    for non_kafka_proto, endpoint in (
        (ConnectionProtocol.REST, "https://partner.example/api"),
        (ConnectionProtocol.WEBHOOK, "https://partner.example/webhook"),
        (ConnectionProtocol.SFTP, "sftp://files.partner.example:22/drops"),
    ):
        bad_non_kafka = ConnectionSpec.create(
            slug=f"bad-{non_kafka_proto.value.lower()}",
            name="Bad Non Kafka",
            category="PARTNER_API",
            vendor="acme_erp",
            protocol=non_kafka_proto,
            endpoint_url=endpoint,
            auth_type=ConnectionAuthType.SASL_SSL,
            secret_ref="ref",
        )
        assert bad_non_kafka.is_err
        assert bad_non_kafka.unwrap_err().code == "UNSUPPORTED_HTTP_AUTH_TYPE"

    valid_kafka = ConnectionSpec.create(
        slug="good-kafka",
        name="Good Kafka",
        category="PARTNER_API",
        vendor="acme_erp",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="broker.partner.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="ref",
    ).unwrap()
    bad_update = valid_kafka.with_updates(auth_type=ConnectionAuthType.API_KEY)
    assert bad_update.is_err
    assert bad_update.unwrap_err().code == "UNSUPPORTED_BROKER_AUTH_TYPE"
