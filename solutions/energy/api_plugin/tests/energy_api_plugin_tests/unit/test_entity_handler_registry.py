"""Focused SRP unit tests for Data Explorer EntityHandlerRegistry and fail-closed PII auditing."""

from __future__ import annotations

import pytest

from audit import PlatformAuditAction
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from energy_api_plugin.application.data_explorer import (
    CanonicalEntitySpec,
    ColumnDataType,
    DataRecordFieldDto,
    DataRecordRowDto,
    EntityColumnSpec,
    EntityHandlerRegistry,
    EntityListContext,
    EntityListPage,
    EntityStorageTier,
    GetDataEntityRecordDetailQuery,
    GetDataEntityRecordDetailUseCase,
    ListDataEntityRecordsQuery,
    ListDataEntityRecordsUseCase,
    default_entity_handler_registry,
)
from energy_api_plugin.ports import DataExplorerEntityKey, RecordDetailSnapshot
from energy_canonical import CanonicalSyncEntityType
from http_api import AuthenticatedOperator, PiiVisibilityMode
from seedwork import DomainError, Result

from ._energy_fakes import InMemoryEnergyOpsStore, InMemoryPlatformOpsStore


def _operator(subject: str = "usr_pii_viewer") -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject=subject,
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("admin",),
        ),
        client_ip="127.0.0.1",
        roles=("admin",),
    )


class _StubEntityHandler:
    def __init__(
        self,
        spec: CanonicalEntitySpec,
        *,
        supports_detail: bool = True,
        source_connection_id: str | None = "ig_con_custom",
    ) -> None:
        self._spec = spec
        self._supports_detail = supports_detail
        self._source_connection_id = source_connection_id
        self.list_calls = 0
        self.detail_calls = 0

    @property
    def spec(self) -> CanonicalEntitySpec:
        return self._spec

    @property
    def supports_detail(self) -> bool:
        return self._supports_detail

    async def list_records(self, ctx: EntityListContext) -> Result[EntityListPage, DomainError]:
        _ = ctx
        self.list_calls += 1
        row = DataRecordRowDto(fields=(DataRecordFieldDto(key="id", value="rec-1"),))
        return Result.ok(EntityListPage(total_count=1, rows=(row,)))

    def serialize_detail(
        self,
        snapshot: RecordDetailSnapshot,
        *,
        visibility_mode: PiiVisibilityMode,
    ) -> DataRecordRowDto:
        self.detail_calls += 1
        return DataRecordRowDto(
            fields=(
                DataRecordFieldDto(key="id", value=snapshot.record_id),
                DataRecordFieldDto(key="mode", value=visibility_mode.value),
            )
        )

    def extract_source_connection_id(self, snapshot: RecordDetailSnapshot) -> str | None:
        _ = snapshot
        return self._source_connection_id


def _make_spec(
    *,
    entity_key: DataExplorerEntityKey,
    canonical_entity_type: CanonicalSyncEntityType | None,
    pii_protected: bool = False,
) -> CanonicalEntitySpec:
    return CanonicalEntitySpec(
        entity_key=entity_key,
        label=entity_key.value.title(),
        canonical_entity_type=canonical_entity_type,
        primary_key="id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=pii_protected,
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )


@pytest.mark.unit
def test_entity_handler_registry_rejects_duplicate_entity_key() -> None:
    h1 = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        )
    )
    h2 = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        )
    )
    with pytest.raises(ValueError, match="Duplicate DataExplorerEntityHandler"):
        EntityHandlerRegistry((h1, h2))


@pytest.mark.unit
def test_entity_handler_registry_allows_multiple_none_canonical_types() -> None:
    none_a = _StubEntityHandler(
        _make_spec(entity_key=DataExplorerEntityKey.METER_EVENTS, canonical_entity_type=None)
    )
    none_b = _StubEntityHandler(
        _make_spec(entity_key=DataExplorerEntityKey.DEVICE_COMMANDS, canonical_entity_type=None)
    )
    ok_reg = EntityHandlerRegistry((none_a, none_b))
    assert len(ok_reg.handlers) == 2


@pytest.mark.unit
def test_entity_handler_registry_rejects_duplicate_canonical_type() -> None:
    dup_a = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        )
    )
    dup_b = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.PREMISES,
            canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        )
    )
    with pytest.raises(ValueError, match="canonical_entity_type"):
        EntityHandlerRegistry((dup_a, dup_b))


@pytest.mark.unit
def test_default_entity_handler_registry_resolves_keys_without_mapping_unscoped_types() -> None:
    reg = default_entity_handler_registry()
    assert len(reg.handlers) == 11
    assert reg.get(DataExplorerEntityKey.CONSUMERS) is not None
    assert reg.get("  CONSUMERS  ") is not None
    assert reg.get("nonexistent_entity") is None
    assert reg.resolve_spec_for_canonical_type("meter_asset") is not None
    assert reg.resolve_spec_for_canonical_type("METER_EVENT") is None
    assert reg.resolve_spec_for_canonical_type("DEVICE_COMMAND") is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_custom_entity_handler_blocks_unmasked_pii_list_before_database_read() -> None:
    handler = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
            pii_protected=True,
        )
    )
    registry = EntityHandlerRegistry((handler,))
    ops_store = InMemoryEnergyOpsStore()
    list_res = await ListDataEntityRecordsUseCase(
        ops_store=ops_store,
        audit_store=InMemoryPlatformOpsStore(),
        registry=registry,
    ).execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )
    assert list_res.is_err
    assert list_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"
    assert handler.list_calls == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_custom_entity_handler_blocks_unmasked_pii_detail_before_database_read() -> None:
    handler = _StubEntityHandler(
        _make_spec(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
            pii_protected=True,
        )
    )
    registry = EntityHandlerRegistry((handler,))

    class _NoReadDetailOpsStore(InMemoryEnergyOpsStore):
        async def get_record_detail_snapshot(
            self, *, entity_type: str, record_id: str
        ) -> RecordDetailSnapshot | None:
            _ = (entity_type, record_id)
            raise AssertionError("DB detail read must not execute when operator is None")

    detail_res = await GetDataEntityRecordDetailUseCase(
        ops_store=_NoReadDetailOpsStore(),
        audit_store=InMemoryPlatformOpsStore(),
        registry=registry,
    ).execute(
        GetDataEntityRecordDetailQuery(
            entity_key=DataExplorerEntityKey.CONSUMERS,
            record_id="rec-1",
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )
    assert detail_res.is_err
    assert detail_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_device_commands_unmasked_list_rejects_missing_operator() -> None:
    use_case = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        audit_store=InMemoryPlatformOpsStore(),
    )

    unauth_res = await use_case.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.DEVICE_COMMANDS,
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )
    assert unauth_res.is_err
    assert unauth_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_device_commands_unmasked_list_audits_empty_page() -> None:
    platform_store = InMemoryPlatformOpsStore()
    use_case = ListDataEntityRecordsUseCase(
        ops_store=InMemoryEnergyOpsStore(),
        audit_store=platform_store,
    )

    ok_res = await use_case.execute(
        ListDataEntityRecordsQuery(
            entity_key=DataExplorerEntityKey.DEVICE_COMMANDS,
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=_operator("usr_audit_dc"),
    )
    assert ok_res.is_ok
    assert ok_res.unwrap().total_count == 0
    assert any(
        entry.action == PlatformAuditAction.PII_RECORD_VIEW.value
        and entry.resource_type == "data:device_commands"
        and entry.resource_id == "*list"
        for entry in platform_store.audit_entries
    )
