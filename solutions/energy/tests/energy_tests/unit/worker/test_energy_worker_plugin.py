"""SRP unit tests for Energy WorkerModuleSpec, connector manifest validation, and correlation resolver."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest

from config import RuntimeSettings
from delivery_ledger import DeliveryExecutorPort
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.manifest import build_module
from energy.workflows.contracts import HES_COMMAND_RESPONSES_TRIGGER_NAME
from energy.workflows.correlation import DeviceCommandStreamCorrelationResolver
from energy.workflows.manifest_loader import (
    extract_energy_egress_rate_limits,
    load_energy_connector_registries_from_manifest,
    validate_energy_connector_manifest_file,
)
from energy.workflows.worker import build_worker_module
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, SoapClientPort
from runtime import load_module_manifests
from runtime.worker import (
    WorkerModuleSpec,
    resolve_worker_modules,
    validate_stream_triggers_against_catalog,
)
from seedwork import DomainError, Result
from storage import ClaimCheckPort
from temporal import discover_workflow_catalog


class _InMemoryCommandRepo:
    def __init__(
        self,
        *,
        batches: Sequence[DeviceCommandBatch] = (),
        commands: Sequence[DeviceCommand] = (),
        raise_on_get: bool = False,
    ) -> None:
        self._batches = {b.id: b for b in batches}
        self._commands = {c.id: c for c in commands}
        self._raise_on_get = raise_on_get

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return self._batches.get(batch_id)

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        for b in self._batches.values():
            if b.source_system == source_system and b.external_batch_id == external_batch_id:
                return b
        return None

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        self._batches[batch.id] = batch
        return Result.ok(batch)

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        if self._raise_on_get:
            raise TimeoutError("simulated DB timeout")
        return self._commands.get(command_id)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        for c in self._commands.values():
            if c.hes_vendor == hes_vendor and c.hes_command_id == hes_command_id:
                return c
        return None

    async def list_commands_by_batch_id(self, batch_id: str) -> tuple[DeviceCommand, ...]:
        return tuple(c for c in self._commands.values() if c.batch_id == batch_id)

    async def list_pending_commands_for_meter(
        self, *, meter_serial: str, command_type: DeviceCommandType
    ) -> tuple[DeviceCommand, ...]:
        _ = (meter_serial, command_type)
        return ()

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for c in commands:
            self._commands[c.id] = c
        return Result.ok(tuple(commands))


@pytest.mark.unit
def test_energy_worker_module_loads_via_entry_point() -> None:
    manifest = build_module()
    worker_mod = build_worker_module()
    assert isinstance(worker_mod, WorkerModuleSpec)
    assert worker_mod.name == "energy"
    assert len(worker_mod.workflow_modules) == 1
    assert len(manifest.passthrough_modules) >= 1
    catalog = discover_workflow_catalog(*worker_mod.workflow_modules)
    triggers = validate_stream_triggers_against_catalog((manifest,), catalog)
    assert HES_COMMAND_RESPONSES_TRIGGER_NAME in triggers

    loaded_manifests = load_module_manifests(("energy",))
    loaded_workers = resolve_worker_modules(loaded_manifests)
    assert len(loaded_workers) == 1
    assert loaded_workers[0].name == "energy"


@pytest.mark.unit
def test_validate_energy_connector_manifest_parses_valid_manifest(tmp_path: Path) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "landis_gyr": {"base_url": "https://lg.example.com/api", "max_rps": 15},
                    "itron": {"endpoint_url": "https://itron.example.com/soap"},
                },
                "mdm": {"oracle_mdm": {"endpoint_url": "https://mdm.example.com/api"}},
                "erp": {"sap_isu": {"base_url": "https://erp.example.com/api", "max_rps": 5.5}},
            }
        ),
        encoding="utf-8",
    )
    parsed = validate_energy_connector_manifest_file(manifest_file)
    limits = extract_energy_egress_rate_limits(parsed)
    assert limits == {"landis_gyr": 15.0, "sap_isu": 5.5}

    worker_mod = build_worker_module()
    settings = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_CONNECTORS_MANIFEST_PATH": str(manifest_file)}
    )
    assert worker_mod.validate_startup_config is not None
    worker_mod.validate_startup_config(settings, None)


@pytest.mark.unit
def test_validate_energy_connector_manifest_rejects_unsupported_vendor(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad.json"
    manifest_file.write_text(
        json.dumps({"hes": {"unknown_hes": {"base_url": "https://x.example.com"}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unsupported HES vendor"):
        validate_energy_connector_manifest_file(manifest_file)


@pytest.mark.unit
def test_validate_energy_connector_manifest_rejects_non_positive_max_rps(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad_rps.json"
    manifest_file.write_text(
        json.dumps({"hes": {"landis_gyr": {"base_url": "https://lg.example.com", "max_rps": 0}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="max_rps"):
        validate_energy_connector_manifest_file(manifest_file)


@pytest.mark.unit
async def test_device_command_correlation_resolver_resolves_by_command_id() -> None:
    now = datetime(2026, 6, 10, 12, 0, tzinfo=UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="EXT-B1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-cmd-batch-1",
        now_utc=now,
    ).unwrap()
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-C1",
        meter_serial="MTR-1",
        service_point_code="SP-1",
        account_number="ACC-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    repo = _InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    resolver = DeviceCommandStreamCorrelationResolver(repo)

    res = await resolver.resolve_signal_target(correlation_key=cmd.id, payload={})
    assert res.is_ok
    target = res.unwrap()
    assert target is not None
    assert target.workflow_id == "wf-cmd-batch-1"
    assert target.record_id == cmd.id
    assert target.is_terminal is False


@pytest.mark.unit
async def test_device_command_correlation_resolver_records_late_signal() -> None:
    now = datetime(2026, 6, 10, 12, 0, tzinfo=UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="EXT-B2",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-cmd-batch-2",
        now_utc=now,
    ).unwrap()
    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-C2",
            meter_serial="MTR-2",
            service_point_code="SP-2",
            account_number="ACC-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.EXPIRED,
            reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
            detail="TTL expired",
            completed_at_utc=now + timedelta(minutes=5),
            dispatched_at_utc=now + timedelta(seconds=1),
            hes_vendor="landis_gyr",
            hes_transport=CommandTransport.KAFKA,
            hes_dispatch_mode=HesDispatchMode.ASYNC_ACCEPTED,
        )
        .unwrap()
    )
    repo = _InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    resolver = DeviceCommandStreamCorrelationResolver(repo)

    late_res = await resolver.record_late_signal(
        record_id=cmd.id,
        payload={"status": "SUCCEEDED", "late": True},
    )
    assert late_res.is_ok
    updated = await repo.get_command_by_id(cmd.id)
    assert updated is not None
    assert updated.late_callback_json == {"status": "SUCCEEDED", "late": True}


@pytest.mark.unit
async def test_device_command_correlation_resolver_returns_transient_on_db_timeout() -> None:
    repo = _InMemoryCommandRepo(raise_on_get=True)
    resolver = DeviceCommandStreamCorrelationResolver(repo)
    res = await resolver.resolve_signal_target(correlation_key="cmd-x", payload={})
    assert res.is_err
    assert res.unwrap_err().code == "STREAM_CORRELATION_DB_UNAVAILABLE"


@pytest.mark.unit
def test_load_energy_connector_registries_wires_all_supported_systems(tmp_path: Path) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "landis_gyr": {"base_url": "https://lg.utility.internal"},
                    "itron": {"endpoint_url": "https://itron.utility.internal/soap"},
                    "zonos": {"base_url": "https://zonos.utility.internal"},
                    "siemens": {"base_url": "https://siemens.utility.internal"},
                    "sensus": {"base_url": "https://sensus.utility.internal"},
                },
                "mdm": {
                    "oracle_mdm": {"endpoint_url": "https://mdm.utility.internal/ingest"},
                    "itron_ee": {"endpoint_url": "https://iee.utility.internal/soap"},
                },
                "erp": {
                    "sap_isu": {"base_url": "https://sap.utility.internal/odata"},
                },
            }
        ),
        encoding="utf-8",
    )
    hes_reg, mdm_reg, erp_reg = load_energy_connector_registries_from_manifest(
        manifest_file,
        http_client=cast("HttpClientPort", object()),
        soap_client=cast("SoapClientPort", object()),
        claim_check_router=cast("ClaimCheckPort", object()),
        delivery_executor=cast("DeliveryExecutorPort", object()),
        gem_repo=cast("GlobalEntityMapRepositoryPort", object()),
    )
    for vendor in ("landis_gyr", "itron", "zonos", "siemens", "sensus"):
        assert hes_reg.resolve(vendor).is_ok
    for mdm in ("oracle_mdm", "itron_ee"):
        assert mdm_reg.resolve(mdm).is_ok
    assert erp_reg.resolve("sap_isu").is_ok


@pytest.mark.unit
@pytest.mark.parametrize("bad_section", [[], False, "", 0])
def test_validate_energy_connector_manifest_rejects_falsy_non_object_section(
    tmp_path: Path,
    bad_section: object,
) -> None:
    manifest_file = tmp_path / "bad_section.json"
    manifest_file.write_text(json.dumps({"hes": bad_section}), encoding="utf-8")
    with pytest.raises(ValueError, match="must be a JSON object"):
        validate_energy_connector_manifest_file(manifest_file)


@pytest.mark.unit
def test_validate_energy_connector_manifest_rejects_case_colliding_duplicate_vendors(
    tmp_path: Path,
) -> None:
    manifest_file = tmp_path / "dup_vendor.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "itron": {"endpoint_url": "https://itron-a.example.com/soap"},
                    "ITRON": {"endpoint_url": "https://itron-b.example.com/soap"},
                }
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate HES vendor"):
        validate_energy_connector_manifest_file(manifest_file)
