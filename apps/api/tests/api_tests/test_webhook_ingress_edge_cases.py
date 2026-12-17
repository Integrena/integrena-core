"""Focused SRP unit tests for ReceiveIngressWebhookUseCase error and spill edge cases."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest

from api.application.webhooks import (
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
)
from api.ports import ConnectionSyncOrchestratorPort
from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
)
from energy_canonical import CanonicalSyncEntityType, ConnectionCategory
from secret_store import SecretProviderPort
from security import HmacSha256Signer
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError
from storage import ObjectStoragePort
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
_SECRET = "super-secret-hmac-key-0123456789"


def _make_hes_conn() -> ConnectionSpec:
    return ConnectionSpec.create(
        slug="lg-hes-east",
        name="Landis+Gyr HES East",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.local",
        now_utc=_NOW,
    ).unwrap()


def _make_webhook_entity(conn_id: str) -> ConnectionEntityConfig:
    return ConnectionEntityConfig.create(
        connection_id=conn_id,
        source_entity_name="premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        sync_mode=SyncMode.WEBHOOK,
        now_utc=_NOW,
    ).unwrap()


def _make_webhook_endpoint(entity_id: str) -> WebhookEndpoint:
    ep = WebhookEndpoint.create(
        endpoint_slug="lg-hes-east",
        name="Landis+Gyr Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="wh_secret_ref",
        now_utc=_NOW,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref=entity_id,
        now_utc=_NOW,
    ).unwrap()
    return replace(ep, event_routes=(route,))


class _StubWebhookEndpointRepo:
    def __init__(self, endpoint: WebhookEndpoint | None = None) -> None:
        self._endpoint = endpoint

    async def get_by_slug(self, endpoint_slug: str) -> WebhookEndpoint | None:
        if self._endpoint is not None and self._endpoint.endpoint_slug == endpoint_slug:
            return self._endpoint
        return None


class _StubConnectionRepo:
    def __init__(
        self,
        conn: ConnectionSpec | None = None,
        entity: ConnectionEntityConfig | None = None,
    ) -> None:
        self._conn = conn
        self._entity = entity

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._conn if self._conn is not None and self._conn.id == connection_id else None

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self._entity if self._entity is not None and self._entity.id == entity_id else None


class _StubSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, name: str) -> Result[str, DomainError]:
        if name in self._secrets:
            return Result.ok(self._secrets[name])
        return Result.fail(
            NotFoundError(
                code="SECRET_NOT_FOUND",
                message=f"Secret '{name}' not found",
                remediation_hint="Mount secret",
            )
        )


class _StubRawEventRepo:
    def __init__(self, *, fail_save: DomainError | None = None) -> None:
        self._fail_save = fail_save
        self.saved: list[RawEventAudit] = []

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        if self._fail_save is not None:
            return Result.fail(self._fail_save)
        self.saved.append(event)
        return Result.ok(event)


class _StubSyncRunRepo:
    def __init__(self, *, fail_on_call: int | None = None) -> None:
        self._fail_on_call = fail_on_call
        self.calls = 0

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.calls += 1
        if self._fail_on_call is not None and self.calls == self._fail_on_call:
            return Result.fail(
                TransientError(
                    code="SYNC_RUN_SAVE_ERROR",
                    message="SyncRun save failed.",
                    remediation_hint="Retry.",
                )
            )
        return Result.ok(run)


class _StubOrchestrator:
    def __init__(self, result: Result[str, DomainError]) -> None:
        self._result = result

    async def trigger_connection_entity_sync(self, **kwargs: object) -> Result[str, DomainError]:
        _ = kwargs
        return self._result


class _StubObjectStorage:
    def __init__(self, result: Result[str, DomainError]) -> None:
        self._result = result

    async def put_partitioned(self, **kwargs: object) -> Result[str, DomainError]:
        _ = kwargs
        return self._result


def _signed_cmd(body: bytes, *, endpoint_slug: str = "lg-hes-east") -> ReceiveIngressWebhookCommand:
    ts_int = int(_NOW.timestamp())
    sig = (
        HmacSha256Signer()
        .sign(secret=_SECRET.encode("utf-8"), payload=body, timestamp_unix=ts_int)
        .unwrap()
    )
    return ReceiveIngressWebhookCommand(
        endpoint_slug=endpoint_slug,
        raw_body=body,
        headers={"X-Integrena-Signature": sig, "X-Integrena-Timestamp": str(ts_int)},
        query_params={},
    )


def _make_uc(
    *,
    raw_repo: _StubRawEventRepo | None = None,
    run_repo: _StubSyncRunRepo | None = None,
    orchestrator_result: Result[str, DomainError] | None = None,
    object_storage: _StubObjectStorage | None = None,
) -> tuple[ReceiveIngressWebhookUseCase, _StubRawEventRepo]:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    effective_raw = raw_repo if raw_repo is not None else _StubRawEventRepo()
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", effective_raw),
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", run_repo or _StubSyncRunRepo()),
        sync_orchestrator=cast(
            "ConnectionSyncOrchestratorPort",
            _StubOrchestrator(orchestrator_result or Result.ok("w1")),
        ),
        object_storage=cast("ObjectStoragePort | None", object_storage),
        secret_provider=cast("SecretProviderPort", _StubSecretProvider({"wh_secret_ref": _SECRET})),
        clock=lambda: _NOW,
    )
    return uc, effective_raw


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_missing_runtime_wiring() -> None:
    uc_unwired = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=None,
        raw_event_repo=None,
        clock=lambda: _NOW,
    )
    res_unwired = await uc_unwired.execute(
        ReceiveIngressWebhookCommand("lg-hes-east", b"{}", {}, {})
    )
    assert res_unwired.unwrap_err().code == "INGRESS_GATEWAY_UNAVAILABLE"

    uc_missing = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(None)),
        raw_event_repo=cast("RawEventAuditRepositoryPort", _StubRawEventRepo()),
        clock=lambda: _NOW,
    )
    res_missing = await uc_missing.execute(
        ReceiveIngressWebhookCommand("missing-slug", b"{}", {}, {})
    )
    assert res_missing.unwrap_err().code == "WEBHOOK_ENDPOINT_NOT_FOUND"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_missing_raw_event_repo() -> None:
    conn = _make_hes_conn()
    entity = _make_webhook_entity(conn.id)
    ep = _make_webhook_endpoint(entity.id)
    uc = ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=cast("WebhookEndpointRepositoryPort", _StubWebhookEndpointRepo(ep)),
        raw_event_repo=None,
        connection_repo=cast("ConnectionRepositoryPort", _StubConnectionRepo(conn, entity)),
        sync_run_repo=cast("SyncRunRepositoryPort", _StubSyncRunRepo()),
        sync_orchestrator=cast("ConnectionSyncOrchestratorPort", _StubOrchestrator(Result.ok("w"))),
        secret_provider=cast("SecretProviderPort", _StubSecretProvider({"wh_secret_ref": _SECRET})),
        clock=lambda: _NOW,
    )
    res = await uc.execute(_signed_cmd(b'{"premise_code":"P1"}'))
    assert res.unwrap_err().code == "INGRESS_GATEWAY_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_rejects_malformed_json_payloads() -> None:
    uc, _ = _make_uc()
    assert (
        await uc.execute(_signed_cmd(b"{not-json"))
    ).unwrap_err().code == "INVALID_WEBHOOK_PAYLOAD"
    assert (await uc.execute(_signed_cmd(b"123"))).unwrap_err().code == "INVALID_WEBHOOK_PAYLOAD"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_handles_array_payload_spill_errors() -> None:
    uc_array, _ = _make_uc()
    arr_res = await uc_array.execute(_signed_cmd(b'[{"premise_code":"P1"}]'))
    assert arr_res.is_ok
    assert arr_res.unwrap().records_accepted == 1

    large_body = b'{"records":[{"blob":"' + (b"x" * 110_000) + b'"}]}'
    large_cmd = _signed_cmd(large_body)
    assert (
        await uc_array.execute(large_cmd)
    ).unwrap_err().code == "INGRESS_OBJECT_STORAGE_UNAVAILABLE"

    uc_spill_fail, _ = _make_uc(
        object_storage=_StubObjectStorage(
            Result.fail(
                TransientError(
                    code="S3_WRITE_FAILED",
                    message="S3 unavailable",
                    remediation_hint="Retry",
                )
            )
        )
    )
    assert (await uc_spill_fail.execute(large_cmd)).unwrap_err().code == "S3_WRITE_FAILED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_webhook_propagates_storage_orchestrator_failures() -> None:
    cmd = _signed_cmd(b'{"premise_code":"P1"}')

    uc_raw_fail, _ = _make_uc(
        raw_repo=_StubRawEventRepo(
            fail_save=ValidationError(
                code="RAW_SAVE_ERR", message="Raw save failed", remediation_hint="Fix"
            )
        )
    )
    assert (await uc_raw_fail.execute(cmd)).unwrap_err().code == "RAW_SAVE_ERR"

    uc_run_fail, _ = _make_uc(run_repo=_StubSyncRunRepo(fail_on_call=1))
    assert (await uc_run_fail.execute(cmd)).unwrap_err().code == "SYNC_RUN_SAVE_ERROR"

    uc_orch_fail, _ = _make_uc(
        run_repo=_StubSyncRunRepo(fail_on_call=2),
        orchestrator_result=Result.fail(
            TransientError(
                code="TEMPORAL_DOWN",
                message="Temporal unreachable",
                remediation_hint="Retry",
            )
        ),
    )
    assert (await uc_orch_fail.execute(cmd)).unwrap_err().code == "TEMPORAL_DOWN"

    uc_wf_save_fail, raw_repo = _make_uc(
        run_repo=_StubSyncRunRepo(fail_on_call=2),
        orchestrator_result=Result.ok("w2"),
    )
    assert (await uc_wf_save_fail.execute(cmd)).unwrap_err().code == "SYNC_RUN_SAVE_ERROR"
    assert raw_repo.saved[-1].status is RawEventStatus.FAILED
