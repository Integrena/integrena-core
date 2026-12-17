"""Focused SRP tests for Data Explorer PII masking, audit logging, and fail-closed PDP guards."""

from __future__ import annotations

import httpx
import pytest

from api import ApiRuntime, create_app
from api.application.data_explorer import (
    GetDataEntityRecordDetailQuery,
    GetDataEntityRecordDetailUseCase,
)
from api.ports import AuthenticatedOperator, DataExplorerEntityKey, PiiVisibilityMode
from audit import PlatformAuditAction
from authz import PlatformCapability
from energy_canonical import Premise
from seedwork import DomainError, Result, TransientError

from ._data_explorer_fixtures import build_explorer_app
from ._fakes import InMemoryOpsStore


@pytest.mark.unit
async def test_data_explorer_masks_pii_without_audit_entry() -> None:
    harness, store, client = build_explorer_app()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        masked_list = await client.get(
            "/api/v1/data/entities/consumers/records", headers=viewer_headers
        )
        assert masked_list.status_code == 200
        masked_body = masked_list.json()
        assert masked_body["pii_masked"] is True
        assert masked_body["rows"][0]["full_name"] == "E*** R***"
        assert masked_body["rows"][0]["email"] == "el***@utility.test"
        assert masked_body["rows"][0]["phone"] == "***-***-0199"

        masked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=viewer_headers,
        )
        assert masked_detail.status_code == 200
        assert masked_detail.json()["pii_masked"] is True
        assert masked_detail.json()["data"]["full_name"] == "E*** R***"
        assert len(store.audit_entries) == 0


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_list_access() -> None:
    harness, store, client = build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_list = await client.get(
            "/api/v1/data/entities/consumers/records",
            headers=admin_headers,
        )
        assert unmasked_list.status_code == 200
        body = unmasked_list.json()
        assert body["pii_masked"] is False
        assert body["rows"][0]["full_name"] == "Elena Rostova"
        assert body["rows"][0]["email"] == "elena.rostova@utility.test"
        assert len(store.audit_entries) == 1
        assert store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert store.audit_entries[0].resource_type == "data:consumers"
        assert store.audit_entries[0].resource_id == "*list"
        assert store.audit_entries[0].metadata["access_mode"] == "list"


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_detail_access() -> None:
    harness, store, client = build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=admin_headers,
        )
        assert unmasked_detail.status_code == 200
        assert unmasked_detail.json()["pii_masked"] is False
        assert unmasked_detail.json()["data"]["full_name"] == "Elena Rostova"
        assert unmasked_detail.json()["data"]["email"] == "elena.rostova@utility.test"
        assert len(store.audit_entries) == 1
        assert store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert store.audit_entries[0].resource_type == "data:consumers"
        assert store.audit_entries[0].metadata["access_mode"] == "detail"


@pytest.mark.unit
async def test_data_explorer_fails_closed_when_pdp_unavailable_on_pii() -> None:
    harness, store, _client = build_explorer_app()
    base_authz = harness.authz_runtime

    class _PiiUnavailableAuthzRuntime:
        async def authorize_request(
            self,
            *,
            bearer_token: str | None,
            required_capability: PlatformCapability | str,
            resource_type: str,
            resource_id: str | None = None,
            org_unit_id: str | None = None,
            client_ip: str | None = None,
        ) -> Result[AuthenticatedOperator, DomainError]:
            if required_capability == PlatformCapability.PII_VIEWER:
                return Result.fail(
                    TransientError(
                        code="AUTHZ_UNAVAILABLE",
                        message="Simulated Local PDP outage for PII check.",
                        remediation_hint="Retry after PDP recovers.",
                    )
                )
            return await base_authz.authorize_request(
                bearer_token=bearer_token,
                required_capability=required_capability,
                resource_type=resource_type,
                resource_id=resource_id,
                org_unit_id=org_unit_id,
                client_ip=client_ip,
            )

    runtime = ApiRuntime(
        authz_runtime=_PiiUnavailableAuthzRuntime(),
        ops_store=store,
    )
    app = create_app(runtime=runtime)
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get("/api/v1/data/entities/consumers/records", headers=headers)
        assert resp.status_code == 503
        assert resp.json()["detail"]["code"] == "AUTHZ_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_data_entity_detail_requires_operator_for_unmasked_pii() -> None:
    premise = Premise.create(premise_code="PRM-PII", street_address="500 Secret Ave").unwrap()
    uc = GetDataEntityRecordDetailUseCase(ops_store=InMemoryOpsStore(premises=(premise,)))

    res = await uc.execute(
        GetDataEntityRecordDetailQuery(
            entity_key=DataExplorerEntityKey.PREMISES,
            record_id=premise.id,
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )

    assert res.is_err
    assert res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"
