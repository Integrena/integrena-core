"""Integration tests for UC-02 CIS, HES, and MDM simulator command endpoints."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
    HesVendor,
)
from energy.workflows.gateways.enterprise import (
    MdmCommandCallbackAdapter,
    RestCisBillingAdapter,
    RestHesDeviceCommandAdapter,
)
from seedwork import DomainError, NotFoundError, Result
from simulators.cis.sap_isu import (
    CisBillingStatusOverride,
    create_sap_isu_simulator_app,
)
from simulators.common import AsgiHttpClientAdapter, FleetScale, UtilityAssetRegistry
from simulators.hes import HesCommandBehavior, HesComponentSimulator
from simulators.mdm.oracle import create_oracle_mdm_simulator_app
from simulators.outage_burst_bench import InMemoryDeliveryLedgerStore


class _StaticConnectionRepo(ConnectionRepositoryPort):
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._connections = connections

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._connections

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return next((c for c in self._connections if c.id == connection_id), None)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self._connections if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        _ = connection_id
        return Result.ok(False)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (checkpoint_cursor, records_synced_delta, synced_at_utc)
        return Result.fail(
            NotFoundError(
                code="ENTITY_NOT_FOUND",
                message=f"Entity '{entity_id}' not found.",
                remediation_hint="Static connection test stub.",
            )
        )

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(False)


def _make_connection(
    *,
    conn_id: str,
    slug: str,
    category: ConnectionCategory,
    vendor: str,
    endpoint_url: str,
) -> ConnectionSpec:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    return ConnectionSpec(
        id=conn_id,
        slug=slug,
        name=slug,
        category=category.value,
        vendor=vendor,
        protocol=ConnectionProtocol.REST,
        auth_type=ConnectionAuthType.NONE,
        endpoint_url=endpoint_url,
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )


def _make_command(
    *,
    cmd_id: str = "dcmd_sim001",
    batch_id: str = "dbat_sim001",
    meter_serial: str = "MTR-SIM-001",
    hes_vendor: str = "landis_gyr",
    hes_command_id: str | None = None,
) -> DeviceCommand:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    return DeviceCommand(
        id=cmd_id,
        batch_id=batch_id,
        external_command_id=f"EXT-{cmd_id}",
        meter_serial=meter_serial,
        service_point_code="SP-SIM-001",
        account_number="ACCT-SIM-001",
        hes_vendor=hes_vendor,
        hes_command_id=hes_command_id,
        status=DeviceCommandStatus.DISPATCHED_ASYNC,
        expires_at_utc=now + timedelta(hours=2),
    )


@pytest.mark.integration
async def test_cis_simulator_returns_live_billing_overrides() -> None:
    sap_app, sap_state = create_sap_isu_simulator_app()
    sap_state.set_billing_override(
        CisBillingStatusOverride(
            account_number="ACCT-PAID",
            is_paid_in_full=True,
        )
    )
    sap_state.set_billing_override(
        CisBillingStatusOverride(
            account_number="ACCT-LIFE",
            is_life_support=True,
            is_critical_infrastructure=True,
        )
    )
    cis_conn = _make_connection(
        conn_id="conn_cis_1",
        slug="sap-isu-cis",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        endpoint_url="http://simulator.local",
    )

    async with AsgiHttpClientAdapter(sap_app) as http_client:
        adapter = RestCisBillingAdapter(
            connection_repo=_StaticConnectionRepo((cis_conn,)),
            http_client=http_client,
        )
        res = await adapter.fetch_billing_status(
            ("ACCT-PAID", "ACCT-LIFE", "ACCT-UNPAID"),
            correlation_id="corr-cis-001",
        )
        assert res.is_ok
        snapshots = res.unwrap()
        assert snapshots["ACCT-PAID"].is_paid_in_full is True
        assert snapshots["ACCT-PAID"].is_life_support is False
        assert snapshots["ACCT-LIFE"].is_life_support is True
        assert snapshots["ACCT-LIFE"].is_critical_infrastructure is True
        assert snapshots["ACCT-UNPAID"].is_paid_in_full is False
        assert snapshots["ACCT-UNPAID"].has_active_dispute_or_payment_plan is False
        assert sap_state.billing_status_requests.total_count == 1


@pytest.mark.integration
async def test_cis_simulator_billing_overrides_http_endpoint_updates_state() -> None:
    sap_app, _sap_state = create_sap_isu_simulator_app()
    async with AsgiHttpClientAdapter(sap_app) as http_client:
        cfg_resp = (
            await http_client.request(
                "POST",
                "http://simulator.local/sim/billing-overrides",
                json_body={
                    "overrides": [
                        {
                            "account_number": "ACCT-DISPUTE",
                            "has_active_dispute_or_payment_plan": True,
                        }
                    ]
                },
            )
        ).unwrap()
        assert cfg_resp.status_code == 200

        lookup_resp = (
            await http_client.request(
                "POST",
                "http://simulator.local/accounts/billing-status",
                json_body={"account_numbers": ["ACCT-DISPUTE"]},
            )
        ).unwrap()
        assert lookup_resp.status_code == 200
        assert b'"has_active_dispute_or_payment_plan":true' in lookup_resp.body_bytes.replace(
            b" ", b""
        )


@pytest.mark.integration
async def test_hes_itron_simulator_executes_sync_terminal_disconnect() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI)
    itron_sim = HesComponentSimulator(hes_vendor=HesVendor.ITRON, registry=registry)
    hes_conn = _make_connection(
        conn_id="conn_hes_itron",
        slug="itron-openway",
        category=ConnectionCategory.HES,
        vendor="itron",
        endpoint_url="http://simulator.local",
    )

    async with AsgiHttpClientAdapter(itron_sim.app) as http_client:
        adapter = RestHesDeviceCommandAdapter(
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        res = await adapter.dispatch_to_connection(
            connection=hes_conn,
            batch_id="dbat_001",
            command=_make_command(hes_vendor="itron"),
            hes_vendor="itron",
            hes_device_id="DEV-ITR-001",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="corr-itr-001",
            expires_at_utc=datetime(2026, 6, 1, 13, 0, tzinfo=UTC),
        )
        assert res.is_ok
        result = res.unwrap()
        assert result.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
        assert result.terminal_status is DeviceCommandStatus.SUCCEEDED
        assert result.outcome_reason_code is DisconnectReasonCode.HES_DISCONNECTED
        assert itron_sim.command_state.dispatched_commands.total_count == 1


@pytest.mark.integration
async def test_hes_landis_simulator_accepts_async_dispatch_with_cancel() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI)
    landis_sim = HesComponentSimulator(hes_vendor=HesVendor.LANDIS_GYR, registry=registry)
    hes_conn = _make_connection(
        conn_id="conn_hes_lg",
        slug="landis-gyr-hes",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        endpoint_url="http://simulator.local",
    )

    async with AsgiHttpClientAdapter(landis_sim.app) as http_client:
        adapter = RestHesDeviceCommandAdapter(
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        async_cmd = _make_command(cmd_id="dcmd_async", meter_serial="MTR-ASYNC")
        async_res = await adapter.dispatch_to_connection(
            connection=hes_conn,
            batch_id="dbat_002",
            command=async_cmd,
            hes_vendor="landis_gyr",
            hes_device_id="DEV-LG-001",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="corr-lg-001",
            expires_at_utc=datetime(2026, 6, 1, 12, 30, tzinfo=UTC),
        )
        assert async_res.is_ok
        dispatched = async_res.unwrap()
        assert dispatched.dispatch_mode is HesDispatchMode.ASYNC_ACCEPTED
        assert dispatched.terminal_status is None

        cb_payload = landis_sim.command_state.build_async_callback_payload(
            hes_command_id=dispatched.hes_command_id,
            status="SUCCEEDED",
        )
        assert cb_payload is not None
        assert cb_payload["command_id"] == "dcmd_async"

        cancel_res = await adapter.cancel_on_connection(
            connection=hes_conn,
            batch_id="dbat_002",
            command=_make_command(
                cmd_id="dcmd_async",
                meter_serial="MTR-ASYNC",
                hes_command_id=dispatched.hes_command_id,
            ),
            reason="TTL_EXPIRED",
            correlation_id="corr-lg-001",
        )
        assert cancel_res.is_ok
        assert cancel_res.unwrap().cancelled is True
        assert landis_sim.command_state.cancelled_commands.total_count == 1


@pytest.mark.integration
async def test_hes_landis_simulator_reports_sync_relay_fault() -> None:
    registry = UtilityAssetRegistry(scale=FleetScale.MINI)
    landis_sim = HesComponentSimulator(hes_vendor=HesVendor.LANDIS_GYR, registry=registry)
    landis_sim.command_state.set_meter_behavior("MTR-FAULT", HesCommandBehavior.RELAY_FAULT)
    hes_conn = _make_connection(
        conn_id="conn_hes_lg",
        slug="landis-gyr-hes",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        endpoint_url="http://simulator.local",
    )

    async with AsgiHttpClientAdapter(landis_sim.app) as http_client:
        adapter = RestHesDeviceCommandAdapter(
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        fault_res = await adapter.dispatch_to_connection(
            connection=hes_conn,
            batch_id="dbat_002",
            command=_make_command(cmd_id="dcmd_fault", meter_serial="MTR-FAULT"),
            hes_vendor="landis_gyr",
            hes_device_id="DEV-LG-002",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="corr-lg-002",
            expires_at_utc=datetime(2026, 6, 1, 12, 30, tzinfo=UTC),
        )
        assert fault_res.is_ok
        faulted = fault_res.unwrap()
        assert faulted.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
        assert faulted.terminal_status is DeviceCommandStatus.FAILED
        assert faulted.outcome_reason_code is DisconnectReasonCode.FAILED_RELAY_FAULT


@pytest.mark.integration
async def test_mdm_simulator_records_idempotent_command_callbacks() -> None:
    mdm_app, mdm_state = create_oracle_mdm_simulator_app()
    mdm_conn = _make_connection(
        conn_id="conn_mdm_1",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        vendor="oracle",
        endpoint_url="http://simulator.local",
    )
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    batch = DeviceCommandBatch(
        id="dbat_cb001",
        external_batch_id="MDM-BATCH-99",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="http://simulator.local/command-callbacks",
        status=DeviceCommandBatchStatus.COMPLETED,
        temporal_workflow_id="remote-disconnect-dbat_cb001",
        raw_event_id="revent_001",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        succeeded_count=1,
        created_at_utc=now,
        completed_at_utc=now + timedelta(minutes=2),
    )
    cmd = _make_command(cmd_id="dcmd_cb001", batch_id="dbat_cb001")

    async with AsgiHttpClientAdapter(mdm_app) as http_client:
        adapter = MdmCommandCallbackAdapter(
            connection_repo=_StaticConnectionRepo((mdm_conn,)),
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        first = await adapter.deliver_command_callback(
            batch=batch,
            commands=(cmd,),
            event_kind="AGGREGATED_FINAL",
            idempotency_key="mdm_cb:dbat_cb001:final",
            correlation_id="corr-mdm-cb-001",
        )
        assert first.is_ok
        assert mdm_state.recorded_command_callbacks.total_count == 1
        rec = mdm_state.recorded_command_callbacks.snapshot()[0]
        assert rec.event_kind == "AGGREGATED_FINAL"
        assert rec.batch_id == "dbat_cb001"
        assert rec.command_count == 1

        replay = await adapter.deliver_command_callback(
            batch=batch,
            commands=(cmd,),
            event_kind="AGGREGATED_FINAL",
            idempotency_key="mdm_cb:dbat_cb001:final",
            correlation_id="corr-mdm-cb-001",
        )
        assert replay.is_ok
        assert replay.unwrap().was_idempotent_replay is True
        assert mdm_state.recorded_command_callbacks.total_count == 1
