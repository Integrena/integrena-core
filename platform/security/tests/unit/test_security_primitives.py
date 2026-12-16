"""Pure zero-mock unit tests for platform/security (SSRF, HMAC webhook auth, secret scrubber)."""

from __future__ import annotations

import ipaddress
import time
from datetime import UTC, datetime

import pytest

from security import (
    MAX_DEPTH_PLACEHOLDER,
    MAX_SCRUB_DEPTH,
    REDACTED_VALUE,
    AsyncSystemDnsResolver,
    HmacSha256Signer,
    HmacSha256Verifier,
    IpAddress,
    SsrfPolicy,
    SsrfViolationReason,
    TimestampWindowValidator,
    evaluate_ip_ssrf_policy,
    is_sensitive_key,
    sanitize_url_for_logging,
    scrub_headers,
    scrub_json_dict,
    scrub_string_value,
    scrub_xml_secrets,
    validate_target_url,
    validate_target_url_async,
)
from seedwork import JsonDict


class _StaticResolver:
    def __init__(self, mapping: dict[str, tuple[IpAddress, ...]]) -> None:
        self._mapping = mapping

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        if hostname not in self._mapping:
            raise OSError(f"NXDOMAIN: {hostname}")
        return self._mapping[hostname]


class _AsyncStaticResolver:
    def __init__(self, mapping: dict[str, tuple[IpAddress, ...]]) -> None:
        self._mapping = mapping

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        if hostname not in self._mapping:
            raise OSError(f"NXDOMAIN: {hostname}")
        return self._mapping[hostname]


@pytest.mark.unit
def test_ssrf_blocks_cloud_imds_metadata_ranges() -> None:
    permissive = SsrfPolicy(allow_private_ips=True, allow_loopback=True, allow_http=True)
    for metadata_ip in (
        "169.254.169.254",  # AWS / Azure / GCP IPv4 IMDS
        "100.100.100.200",  # Alibaba Cloud IMDS
        "192.0.0.192",  # Oracle Cloud metadata
        "fd00:ec2::254",  # AWS IPv6 IMDS
        "fe80::1",  # IPv6 link-local
        "::ffff:169.254.169.254",  # IPv4-mapped AWS IMDS
        "::ffff:100.100.100.200",  # IPv4-mapped Alibaba IMDS
    ):
        ip = ipaddress.ip_address(metadata_ip)
        assert evaluate_ip_ssrf_policy(ip, permissive) is SsrfViolationReason.METADATA_IP_BLOCKED

    res = validate_target_url("http://169.254.169.254/latest/meta-data/", policy=permissive)
    assert res.is_err
    assert res.unwrap_err().code == "SSRF_BLOCKED"


@pytest.mark.unit
def test_ssrf_blocks_ipv4_compatible_siit_sitelocal_tunnels() -> None:
    strict = SsrfPolicy()
    private_mode = SsrfPolicy(allow_private_ips=True)

    for blocked_ip in (
        "100.64.0.1",  # CGNAT
        "0.0.0.1",  # RFC 1122 0.0.0.0/8
        "::169.254.169.254",  # IPv4-compatible IPv6 (::/96)
        "::127.0.0.1",  # IPv4-compatible loopback
        "::ffff:0:169.254.169.254",  # RFC 2765 SIIT IPv4-translated
        "fec0::1",  # Deprecated RFC 3879 site-local
        "2002:a9fe:a9fe::1",  # 6to4 tunnel
        "2001::1",  # Teredo tunnel
        "64:ff9b::a9fe:a9fe",  # NAT64
        "224.0.0.1",  # Multicast
        "::",  # Unspecified IPv6
    ):
        ip = ipaddress.ip_address(blocked_ip)
        assert evaluate_ip_ssrf_policy(ip, strict) is SsrfViolationReason.RESERVED_IP_BLOCKED
        assert evaluate_ip_ssrf_policy(ip, private_mode) is SsrfViolationReason.RESERVED_IP_BLOCKED


@pytest.mark.unit
def test_ssrf_allows_private_ranges_only_when_policy_permits() -> None:
    strict = SsrfPolicy()
    private_mode = SsrfPolicy(allow_private_ips=True)

    assert evaluate_ip_ssrf_policy(ipaddress.ip_address("10.20.30.40"), private_mode) is None
    assert evaluate_ip_ssrf_policy(ipaddress.ip_address("fd12:3456:789a::1"), private_mode) is None
    assert (
        evaluate_ip_ssrf_policy(ipaddress.ip_address("fd12:3456:789a::1"), strict)
        is SsrfViolationReason.PRIVATE_IP_BLOCKED
    )
    assert (
        evaluate_ip_ssrf_policy(ipaddress.ip_address("127.0.0.1"), strict)
        is SsrfViolationReason.LOOPBACK_IP_BLOCKED
    )

    cidr_policy = SsrfPolicy(allowed_cidrs=(ipaddress.IPv4Network("100.64.10.0/24"),))
    assert evaluate_ip_ssrf_policy(ipaddress.ip_address("100.64.10.5"), cidr_policy) is None


@pytest.mark.unit
def test_ssrf_rejects_malformed_urls_idna_ip_zone_ids() -> None:
    for bad_url in (
        "",
        "https://[invalid",
        "https://hes.utility.example:99999/api",
        "https://hes.utility.example:abc/api",
        "https://user:pass@hes.utility.example/api",
        "https://hes.utility.example/api\r\nX-Injected: 1",
        "https://[fe80::1%25eth0]/api",
        "https://hes\\evil.example/api",
        "https://0177.0.0.1/admin",
        "https://0x7f000001/admin",
        "https://2130706433/admin",
        "https://127.1/admin",
        "https://169\u3002254\u3002169\u3002254/latest/meta-data/",
        "https:///no-host",
    ):
        res = validate_target_url(bad_url)
        assert res.is_err, f"Expected SSRF_BLOCKED for {bad_url!r}"
        assert res.unwrap_err().code == "SSRF_BLOCKED"


@pytest.mark.unit
def test_ssrf_rejects_non_finite_dns_timeouts() -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        AsyncSystemDnsResolver(timeout_seconds=float("nan"))
    with pytest.raises(ValueError, match="timeout_seconds"):
        AsyncSystemDnsResolver(timeout_seconds=float("inf"))
    with pytest.raises(ValueError, match="timeout_seconds"):
        AsyncSystemDnsResolver(timeout_seconds=0.0)


@pytest.mark.unit
def test_sanitize_url_for_logging_handles_malformed_ports_control_chars() -> None:
    assert (
        sanitize_url_for_logging("https://user:secret@hes.utility.example:8443/api?token=abc#frag")
        == "https://hes.utility.example:8443/api"
    )
    assert sanitize_url_for_logging("https://hes.utility.example:99999/api") == "<invalid-url>"
    assert sanitize_url_for_logging("https://[invalid") == "<invalid-url>"
    assert sanitize_url_for_logging("not-a-url") == "<invalid-url>"
    assert (
        sanitize_url_for_logging("https://hes.utility.example/api\r\ninjected")
        == "https://hes.utility.example/apiinjected"
    )


@pytest.mark.unit
async def test_ssrf_async_validation_supports_sync_async_resolvers() -> None:
    sync_resolver = _StaticResolver(
        {
            "hes.utility.example": (ipaddress.ip_address("93.184.216.34"),),
            "sap.internal.corp": (ipaddress.ip_address("10.20.30.40"),),
            "empty.example": (),
        }
    )
    async_resolver = _AsyncStaticResolver(
        {"hes.utility.example": (ipaddress.ip_address("93.184.216.34"),)}
    )

    ok_sync = (
        await validate_target_url_async("https://hes.utility.example/api", resolver=sync_resolver)
    ).unwrap()
    assert str(ok_sync.primary_ip) == "93.184.216.34"

    ok_async = (
        await validate_target_url_async("https://hes.utility.example/api", resolver=async_resolver)
    ).unwrap()
    assert ok_async.hostname == "hes.utility.example"

    assert (
        validate_target_url("http://hes.utility.example/api", resolver=sync_resolver)
        .unwrap_err()
        .code
        == "SSRF_BLOCKED"
    )
    assert (
        validate_target_url(
            "https://hes.utility.example/api",
            policy=SsrfPolicy(allowed_hosts=frozenset({"other.example"})),
            resolver=sync_resolver,
        )
        .unwrap_err()
        .code
        == "SSRF_BLOCKED"
    )
    assert (
        validate_target_url("https://sap.internal.corp/odata", resolver=sync_resolver)
        .unwrap_err()
        .code
        == "SSRF_BLOCKED"
    )
    allowed_private = validate_target_url(
        "https://sap.internal.corp/odata",
        policy=SsrfPolicy(allow_private_ips=True),
        resolver=sync_resolver,
    ).unwrap()
    assert str(allowed_private.primary_ip) == "10.20.30.40"
    assert (
        validate_target_url("https://unknown.invalid/api", resolver=sync_resolver).unwrap_err().code
        == "SSRF_UNRESOLVABLE_HOST"
    )
    assert (
        validate_target_url("https://empty.example/api", resolver=sync_resolver).unwrap_err().code
        == "SSRF_UNRESOLVABLE_HOST"
    )


@pytest.mark.unit
def test_hmac_verifier_supports_dual_key_rotation() -> None:
    now = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
    ts = int(now.timestamp())
    old_secret = b"old-utility-secret"
    new_secret = b"new-utility-secret"
    payload = b'{"event":"work_order.created","id":"WO-1"}'

    signer = HmacSha256Signer()
    verifier = HmacSha256Verifier(max_past_seconds=300, max_future_seconds=30)
    old_sig = signer.sign(secret=old_secret, payload=payload, timestamp_unix=ts).unwrap()

    assert (
        verifier.verify(
            secret=(new_secret, old_secret),
            payload=payload,
            timestamp_unix=ts,
            provided_signature=f"sha256={old_sig}",
            now_utc=now,
        ).unwrap()
        is True
    )


@pytest.mark.unit
def test_hmac_verifier_rejects_non_ascii_whitespace_hex_signatures() -> None:
    now = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
    ts = int(now.timestamp())
    secret = b"utility-secret"
    payload = b'{"id":"1"}'

    signer = HmacSha256Signer()
    verifier = HmacSha256Verifier(max_past_seconds=300, max_future_seconds=30)
    valid_sig = signer.sign(secret=secret, payload=payload, timestamp_unix=ts).unwrap()

    # Non-ASCII signature returns structured failure
    assert (
        verifier.verify(
            secret=secret,
            payload=payload,
            timestamp_unix=ts,
            provided_signature="sha256=" + ("é" * 64),
            now_utc=now,
        )
        .unwrap_err()
        .code
        == "INVALID_WEBHOOK_SIGNATURE"
    )
    # Whitespace embedded inside hex signature is strictly rejected (m2)
    spaced_sig = f"{valid_sig[:32]} {valid_sig[32:]}"
    assert (
        verifier.verify(
            secret=secret,
            payload=payload,
            timestamp_unix=ts,
            provided_signature=spaced_sig,
            now_utc=now,
        )
        .unwrap_err()
        .code
        == "INVALID_WEBHOOK_SIGNATURE"
    )
    # Short hex digest (<32 bytes) rejected
    assert (
        verifier.verify(
            secret=secret,
            payload=payload,
            timestamp_unix=ts,
            provided_signature="ab" * 16,
            now_utc=now,
        )
        .unwrap_err()
        .code
        == "INVALID_WEBHOOK_SIGNATURE"
    )


@pytest.mark.unit
def test_hmac_verifier_enforces_asymmetric_timestamp_window() -> None:
    now = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)
    ts = int(now.timestamp())
    secret = b"new-utility-secret"
    payload = b'{"event":"work_order.created"}'

    signer = HmacSha256Signer()
    verifier = HmacSha256Verifier(max_past_seconds=300, max_future_seconds=30)

    future_sig = signer.sign(secret=secret, payload=payload, timestamp_unix=ts + 60).unwrap()
    assert (
        verifier.verify(
            secret=secret,
            payload=payload,
            timestamp_unix=ts + 60,
            provided_signature=future_sig,
            now_utc=now,
        )
        .unwrap_err()
        .code
        == "WEBHOOK_TIMESTAMP_OUT_OF_WINDOW"
    )

    past_sig = signer.sign(secret=secret, payload=payload, timestamp_unix=ts - 60).unwrap()
    assert (
        verifier.verify(
            secret=secret,
            payload=payload,
            timestamp_unix=ts - 60,
            provided_signature=past_sig,
            now_utc=now,
        ).unwrap()
        is True
    )

    assert (
        verifier.verify(
            secret=b"",
            payload=payload,
            timestamp_unix=ts,
            provided_signature=past_sig,
            now_utc=now,
        )
        .unwrap_err()
        .code
        == "EMPTY_WEBHOOK_SECRET"
    )
    assert (
        signer.sign(secret=b"", payload=payload, timestamp_unix=ts).unwrap_err().code
        == "EMPTY_WEBHOOK_SECRET"
    )
    assert (
        signer.sign(secret=secret, payload=payload, timestamp_unix=-1).unwrap_err().code
        == "INVALID_WEBHOOK_TIMESTAMP"
    )
    assert (
        TimestampWindowValidator()
        .validate(ts, now_utc=datetime(2026, 11, 1, 12, 0, 0))
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )
    with pytest.raises(ValueError, match="max_past_seconds"):
        TimestampWindowValidator(max_past_seconds=0)
    with pytest.raises(ValueError, match="max_future_seconds"):
        TimestampWindowValidator(max_future_seconds=0)


@pytest.mark.unit
def test_scrubber_redacts_headers_json_non_http_dsns() -> None:
    assert is_sensitive_key("") is False
    scrubbed_hdrs = scrub_headers(
        {
            "Authorization": "Bearer super-secret-jwt",
            "X-API-Key": "key-123",
            "X-Custom": "Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",
            "Content-Type": "application/json",
        }
    )
    assert scrubbed_hdrs["Authorization"] == REDACTED_VALUE
    assert scrubbed_hdrs["X-API-Key"] == REDACTED_VALUE
    assert scrubbed_hdrs["X-Custom"] == f"Bearer {REDACTED_VALUE}"
    assert scrubbed_hdrs["Content-Type"] == "application/json"

    scrubbed_body = scrub_json_dict(
        {
            "meterSerial": "MTR-1",
            "token_count": 42,
            "next_page_token": "cursor-page-2",
            "hes_endpoint_key": "landis_north",
            "privateKey": "pem-secret",
            "pwd": "legacy-password",
            "passphrase": "vault-passphrase",
            "jwt": "eyJ.secret.jwt",
            "sessionId": "sess-999",
            "endpointUrl": "https://svc:s3cr3t@sap.internal.corp/odata",
            "dbDsn": "postgresql://integrena:pg_s3cr3t@db.internal:5432/cell",
            "sftpDsn": "sftp://svc:sftp_s3cr3t@sftp.utility.example/out",
            "auth": {"client_secret": "s3cr3t", "items": [{"access_token": "tok"}]},
        }
    )
    assert scrubbed_body["meterSerial"] == "MTR-1"
    assert scrubbed_body["token_count"] == 42
    assert scrubbed_body["next_page_token"] == "cursor-page-2"
    assert scrubbed_body["hes_endpoint_key"] == "landis_north"
    assert scrubbed_body["privateKey"] == REDACTED_VALUE
    assert scrubbed_body["pwd"] == REDACTED_VALUE
    assert scrubbed_body["passphrase"] == REDACTED_VALUE
    assert scrubbed_body["jwt"] == REDACTED_VALUE
    assert scrubbed_body["sessionId"] == REDACTED_VALUE
    assert scrubbed_body["endpointUrl"] == f"https://{REDACTED_VALUE}@sap.internal.corp/odata"
    assert scrubbed_body["dbDsn"] == f"postgresql://{REDACTED_VALUE}@db.internal:5432/cell"
    assert scrubbed_body["sftpDsn"] == f"sftp://{REDACTED_VALUE}@sftp.utility.example/out"

    pem_text = "-----BEGIN RSA PRIVATE KEY-----\nMIIE...\n-----END RSA PRIVATE KEY-----"
    assert scrub_string_value(pem_text) == REDACTED_VALUE
    ec_pem = "prefix -----BEGIN EC PRIVATE KEY-----\nABCD\n-----END EC PRIVATE KEY----- suffix"
    assert scrub_string_value(ec_pem) == f"prefix {REDACTED_VALUE} suffix"


@pytest.mark.unit
def test_scrubber_redacts_xml_elements_attributes_preserving_self_closing() -> None:
    xml = (
        "<soap:Header>"
        '<MultiSpeakMsgHeader UserID="svc" Pwd="ms-secret-1" api_key="ak-88" />'
        "<Token />"
        "<KeepMe>visible-data</KeepMe>"
        '<wsse:BinarySecurityToken EncodingType="b64">bin-tok-99</wsse:BinarySecurityToken>'
        "<AccessToken>acc-tok-77</AccessToken>"
        "<Api_Key>xml-api-key-55</Api_Key>"
        "<AccessKey>xml-access-key-44</AccessKey>"
        "<Authorization>Bearer xml-auth-33</Authorization>"
        "</soap:Header>"
    )
    redacted_xml = scrub_xml_secrets(xml)
    for secret in (
        "ms-secret-1",
        "ak-88",
        "bin-tok-99",
        "acc-tok-77",
        "xml-api-key-55",
        "xml-access-key-44",
        "xml-auth-33",
    ):
        assert secret not in redacted_xml
    assert 'Pwd="[REDACTED]"' in redacted_xml
    assert 'api_key="[REDACTED]"' in redacted_xml
    assert "<Token />" in redacted_xml
    assert "<KeepMe>visible-data</KeepMe>" in redacted_xml


@pytest.mark.unit
def test_scrubber_enforces_max_depth_placeholder() -> None:
    deep: JsonDict = {"leaf": "ok"}
    for _ in range(MAX_SCRUB_DEPTH + 4):
        deep = {"nested": deep}
    scrubbed_deep = scrub_json_dict(deep)

    cursor: object = scrubbed_deep
    for _ in range(MAX_SCRUB_DEPTH + 1):
        assert isinstance(cursor, dict)
        cursor = cursor["nested"]
    assert cursor == MAX_DEPTH_PLACEHOLDER


@pytest.mark.unit
def test_scrubber_runs_in_linear_time_on_adversarial_pem_xml_inputs() -> None:
    hostile_pem = "-----BEGIN RSA PRIVATE KEY-----" * 2000
    t0 = time.monotonic()
    res_pem = scrub_string_value(hostile_pem)
    elapsed_pem = time.monotonic() - t0
    assert elapsed_pem < 0.25
    assert res_pem == hostile_pem

    hostile_xml = "<Password>secret" * 2000
    t1 = time.monotonic()
    res_xml = scrub_xml_secrets(hostile_xml)
    elapsed_xml = time.monotonic() - t1
    assert elapsed_xml < 0.25
    assert REDACTED_VALUE in res_xml


@pytest.mark.unit
def test_sanitize_url_for_logging_handles_schemeless_kafka_and_sftp_endpoints() -> None:
    assert (
        sanitize_url_for_logging("redpanda:9092,redpanda-2:9093") == "redpanda:9092,redpanda-2:9093"
    )
    assert (
        sanitize_url_for_logging("sftp://ops:topsecret@files.utility.internal:22/drops?token=abc")
        == "sftp://files.utility.internal:22/drops"
    )
    assert (
        sanitize_url_for_logging("files.utility.internal:22/drops?secret=1")
        == "files.utility.internal:22/drops"
    )
    assert sanitize_url_for_logging("not-a-url") == "<invalid-url>"
