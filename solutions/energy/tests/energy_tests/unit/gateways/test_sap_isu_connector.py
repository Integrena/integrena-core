"""SRP unit tests for SapIsuErpConnector OData synchronization and GEM reconciliation."""

from __future__ import annotations

import json
from decimal import Decimal

import httpx
import pytest

from delivery_ledger import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    GemEntityType,
    MeterAsset,
    ServiceOrder,
    ServiceOrderType,
    WorkOrder,
)
from energy.workflows.gateways.enterprise import SapIsuErpConnector
from entity_map import GlobalEntityMapEntry
from http_client import ResilientHttpClient

from ._transport_ledger_fakes import (
    InMemoryDeliveryLedgerRepo,
    InMemoryGemRepo,
    StaticResolver,
    utc,
)


@pytest.mark.unit
async def test_sap_isu_handles_patch_request_id_odata_header_missing_id_reconciliation() -> None:
    sap_requests: list[tuple[str, str, dict[str, object]]] = []

    def _sap_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8"))
        sap_requests.append((request.method, url, body))
        if "no-id" in url:
            return httpx.Response(204)
        if "entity-header" in url:
            return httpx.Response(
                204,
                headers={
                    "OData-EntityId": (
                        "https://sap.utility.example/sap/opu/odata/sap/ISU_DEVICE_SRV/"
                        "Devices('EQ''900')"
                    )
                },
            )
        if request.method == "POST":
            return httpx.Response(201, json={"d": {"OrderId": "SAP'DOC-1"}})
        # PATCH returning 200 OK with transient requestId MUST NOT corrupt GEM external_id (C11)
        return httpx.Response(200, json={"requestId": "TRANSIENT-REQ-999"})

    repo = InMemoryDeliveryLedgerRepo()
    gem_repo = InMemoryGemRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    (
        await gem_repo.upsert(
            GlobalEntityMapEntry.create(
                entity_type=GemEntityType.SERVICE_POINT,
                canonical_id="SP-1",
                external_system="sap_isu",
                external_id="SAP-INST-AUTO-99",
                now_utc=utc(0),
            ).unwrap()
        )
    ).unwrap()

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        transport=httpx.MockTransport(_sap_handler),
    ) as http_client:
        sap = SapIsuErpConnector(
            base_url="https://sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        so = ServiceOrder.create(
            external_order_id="CIS-SO-1",
            service_point_id="SP-1",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=utc(1),
            meter_serial="MTR-1",
        ).unwrap()

        sync1 = (await sap.sync_service_order(so, idempotency_key="sap:so:1")).unwrap()
        assert sync1.external_entity_id == "SAP'DOC-1"
        assert sap_requests[0][0] == "POST"
        assert sap_requests[0][2]["InstallationId"] == "SAP-INST-AUTO-99"

        # Unchanged payload skipped without network call
        sync2 = (await sap.sync_service_order(so, idempotency_key="sap:so:noop")).unwrap()
        assert sync2.skipped_unchanged is True
        assert sync2.delivery_receipt is None

        # PATCH escapes single quote as '' before URL encoding & preserves SAP'DOC-1 in GEM (C11, M14)
        so_val = so.mark_validated(updated_at_utc=utc(2)).unwrap()
        sync3 = (await sap.sync_service_order(so_val, idempotency_key="sap:so:patch")).unwrap()
        assert sync3.external_entity_id == "SAP'DOC-1"
        assert sap_requests[1][0] == "PATCH"
        assert "('SAP%27%27DOC-1')" in sap_requests[1][1]

        # POST returning 204 + OData-EntityId extracts real SAP key cleanly (C11)
        sap_hdr = SapIsuErpConnector(
            base_url="https://entity-header.sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        asset = MeterAsset.create(
            meter_serial="MTR-SAP-1",
            iana_timezone="UTC",
            effective_from_utc=utc(1),
            multiplier=Decimal("1"),
        ).unwrap()
        asset_sync = (await sap_hdr.sync_meter_asset(asset, idempotency_key="sap:mtr:hdr")).unwrap()
        assert asset_sync.external_entity_id == "EQ'900"

        # POST returning 204 with NO body and NO header fails with GEM_SYNC_RECONCILIATION_REQUIRED (C11)
        sap_no_id = SapIsuErpConnector(
            base_url="https://no-id.sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        wo = WorkOrder.create(
            external_work_order_id="MAX-WO-NOID",
            service_point_id="SP-1",
            work_type="METER_VERIFY",
            created_at_utc=utc(1),
        ).unwrap()
        no_id_err = (
            await sap_no_id.sync_work_order(wo, idempotency_key="sap:wo:noid")
        ).unwrap_err()
        assert no_id_err.code == "GEM_SYNC_RECONCILIATION_REQUIRED"
        assert (
            await gem_repo.resolve_external_id(
                entity_type=GemEntityType.WORK_ORDER,
                canonical_id=wo.id,
                external_system="sap_isu",
            )
            is None
        )

        # Post-delivery GEM upsert failure surfaces GEM_SYNC_RECONCILIATION_REQUIRED
        sap_fail_gem = SapIsuErpConnector(
            base_url="https://sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=InMemoryGemRepo(fail_upsert=True),
        )
        wo2 = WorkOrder.create(
            external_work_order_id="MAX-WO-SPLIT",
            service_point_id="SP-1",
            work_type="METER_VERIFY",
            created_at_utc=utc(1),
        ).unwrap()
        assert (
            await sap_fail_gem.sync_work_order(wo2, idempotency_key="sap:wo:split")
        ).unwrap_err().code == "GEM_SYNC_RECONCILIATION_REQUIRED"
