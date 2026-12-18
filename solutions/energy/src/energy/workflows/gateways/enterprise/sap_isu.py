"""Outbound SAP IS-U ERP/CIS connector with GEM crosswalk resolution, OData PATCH/POST & Two-Phase Ledger."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from urllib.parse import quote, unquote

import structlog

from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    DeliverySourceRefType,
    GemEntityType,
    MeterAsset,
    MeterHesBinding,
    ServiceOrder,
    TargetSystem,
    WorkOrder,
)
from energy.workflows.gateways.ports.outbound import ErpSyncResult, to_delivery_failure
from entity_map import (
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from http_client import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, ValidationError

logger = structlog.get_logger(__name__)

_SAP_ENTITY_ID_KEYS: tuple[str, ...] = (
    "OrderId",
    "ServiceOrderId",
    "ServiceOrder",
    "WorkOrderId",
    "WorkOrder",
    "DeviceId",
    "Equipment",
    "Aufnr",
    "id",
    "ID",
)
_ODATA_STRING_KEY_RE = re.compile(r"\((?:[A-Za-z_][A-Za-z0-9_]*=)?'((?:[^']|'')+)'\)")
_ODATA_NUMERIC_KEY_RE = re.compile(r"\((?:[A-Za-z_][A-Za-z0-9_]*=)?(\d+)\)")


def _extract_sap_entity_id(resp_json: JsonDict, headers: Mapping[str, str]) -> str | None:
    """Extract permanent SAP entity key from OData v2/v4 JSON body or OData-EntityId/Location."""
    candidates: list[JsonDict] = [resp_json]
    odata_d = resp_json.get("d")
    if isinstance(odata_d, dict):
        candidates.insert(0, odata_d)
    for source in candidates:
        for key in _SAP_ENTITY_ID_KEYS:
            val = source.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
            if isinstance(val, int) and not isinstance(val, bool):
                return str(val)

    for header_name in ("odata-entityid", "location"):
        header_val = next(
            (v.strip() for k, v in headers.items() if k.lower() == header_name and v.strip()),
            None,
        )
        if not header_val:
            continue
        str_match = _ODATA_STRING_KEY_RE.search(header_val)
        if str_match is not None:
            decoded = unquote(str_match.group(1)).replace("''", "'").strip()
            if decoded:
                return decoded
        num_match = _ODATA_NUMERIC_KEY_RE.search(header_val)
        if num_match is not None:
            return num_match.group(1)
    return None


class SapIsuErpConnector:
    """Stateless SAP IS-U OData/REST connector for Service Orders, Work Orders & Meter Assets."""

    def __init__(
        self,
        *,
        base_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        gem_repo: GlobalEntityMapRepositoryPort | None = None,
    ) -> None:
        self._base_url = validate_endpoint_url_format(base_url, field_name="base_url")
        self._http = http_client
        self._delivery = delivery_executor
        self._gem_repo = gem_repo

    @property
    def target_system(self) -> str:
        return TargetSystem.SAP_ISU.value

    async def _resolve_installation_id(
        self,
        *,
        canonical_service_point_id: str | None,
        override: str | None,
    ) -> str | None:
        if override is not None and override.strip():
            return override.strip()
        if canonical_service_point_id and self._gem_repo is not None:
            resolved = await self._gem_repo.resolve_external_id(
                entity_type=GemEntityType.SERVICE_POINT,
                canonical_id=canonical_service_point_id,
                external_system=self.target_system,
            )
            if resolved is not None:
                return resolved.external_id
        return canonical_service_point_id

    async def _sync_entity(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        source_ref_type: DeliverySourceRefType,
        endpoint_path: str,
        payload: JsonDict,
        idempotency_key: str,
        correlation_id: str | None,
    ) -> Result[ErpSyncResult, DomainError]:
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        payload_sha = hashlib.sha256(payload_bytes).hexdigest()

        existing_gem: GlobalEntityMapEntry | None = None
        if self._gem_repo is not None:
            existing_gem = await self._gem_repo.resolve_external_id(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=self.target_system,
            )
            if existing_gem is not None and existing_gem.last_synced_hash == payload_sha:
                return Result.ok(
                    ErpSyncResult(
                        delivery_receipt=None,
                        external_entity_id=existing_gem.external_id,
                        payload_sha256=payload_sha,
                        skipped_unchanged=True,
                    )
                )

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        if correlation_id:
            headers["X-Correlation-Id"] = correlation_id

        if existing_gem is not None:
            http_method = "PATCH"
            odata_escaped = existing_gem.external_id.replace("'", "''")
            escaped_key = quote(odata_escaped, safe="")
            url = f"{self._base_url}{endpoint_path}('{escaped_key}')"
        else:
            http_method = "POST"
            url = f"{self._base_url}{endpoint_path}"

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._http.request(
                http_method,
                url,
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="SAP_ISU",
                            target_label=f"SAP IS-U ({entity_type.value})",
                            snapshot=snap,
                            resp_json=resp_json,
                        )
                    )
                )
            ext_id: str | None = (
                existing_gem.external_id
                if existing_gem is not None
                else _extract_sap_entity_id(resp_json, snap.headers)
            )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=ext_id,
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=DeliveryTransport.REST,
                source_ref_type=source_ref_type,
                source_ref_id=canonical_id,
                correlation_id=correlation_id,
                record_count=1,
                payload_bytes=payload_bytes,
                request_payload_json=payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        external_id = receipt.external_ack_id

        if self._gem_repo is not None:
            if not external_id:
                logger.error(
                    "sap_isu_post_delivery_missing_external_id_reconciliation_required",
                    delivery_ledger_id=receipt.delivery_ledger_id,
                    canonical_id=canonical_id,
                    entity_type=entity_type.value,
                )
                return Result.fail(
                    ConflictError(
                        code="GEM_SYNC_RECONCILIATION_REQUIRED",
                        message=(
                            f"SAP IS-U committed {entity_type.value} '{canonical_id}' "
                            f"(delivery_ledger_id='{receipt.delivery_ledger_id}'), "
                            "but returned no SAP entity ID in response body or OData-EntityId/Location headers."
                        ),
                        remediation_hint=(
                            "Query SAP IS-U for the created entity ID and record it in "
                            "global_entity_map without re-posting to SAP IS-U."
                        ),
                    )
                )
            now = datetime.now(UTC)
            gem_res = GlobalEntityMapEntry.create(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=self.target_system,
                external_id=external_id,
                now_utc=now,
                last_synced_hash=payload_sha,
                last_synced_at_utc=now,
            )
            if gem_res.is_err:
                gem_err = gem_res.unwrap_err()
                logger.error(
                    "sap_isu_post_delivery_gem_validation_failed",
                    delivery_ledger_id=receipt.delivery_ledger_id,
                    canonical_id=canonical_id,
                    external_id=external_id,
                    error_code=gem_err.code,
                )
                return Result.fail(
                    ConflictError(
                        code="GEM_SYNC_RECONCILIATION_REQUIRED",
                        message=(
                            f"SAP IS-U committed external_id='{external_id}' "
                            f"(delivery_ledger_id='{receipt.delivery_ledger_id}'), "
                            f"but GEM entry creation failed: {gem_err.message}"
                        ),
                        remediation_hint=(
                            "Reconcile global_entity_map using the committed delivery_ledger_id "
                            "and external_id without re-posting to SAP IS-U."
                        ),
                    )
                )
            upsert_res = await self._gem_repo.upsert(gem_res.unwrap())
            if upsert_res.is_err:
                upsert_err = upsert_res.unwrap_err()
                logger.error(
                    "sap_isu_post_delivery_gem_reconciliation_required",
                    delivery_ledger_id=receipt.delivery_ledger_id,
                    canonical_id=canonical_id,
                    external_id=external_id,
                    entity_type=entity_type.value,
                    error_code=upsert_err.code,
                )
                return Result.fail(
                    ConflictError(
                        code="GEM_SYNC_RECONCILIATION_REQUIRED",
                        message=(
                            f"SAP IS-U committed external_id='{external_id}' "
                            f"(delivery_ledger_id='{receipt.delivery_ledger_id}'), "
                            f"but GEM upsert failed: {upsert_err.message}"
                        ),
                        remediation_hint=(
                            "Reconcile global_entity_map using the committed delivery_ledger_id "
                            "and external_id without re-posting to SAP IS-U."
                        ),
                    )
                )

        return Result.ok(
            ErpSyncResult(
                delivery_receipt=receipt,
                external_entity_id=external_id,
                payload_sha256=payload_sha,
                skipped_unchanged=False,
            )
        )

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        installation_id = await self._resolve_installation_id(
            canonical_service_point_id=order.service_point_id,
            override=external_service_point_id,
        )
        payload: JsonDict = {
            "CanonicalOrderId": order.id,
            "ExternalOrderId": order.external_order_id,
            "InstallationId": installation_id,
            "OrderType": order.order_type.value,
            "Status": order.status.value,
            "MeterSerial": order.meter_serial,
            "PremiseId": order.premise_id,
            "RequestedAtUtc": order.requested_at_utc.isoformat(),
        }
        return await self._sync_entity(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id=order.id,
            source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
            endpoint_path="/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders",
            payload=payload,
            idempotency_key=idempotency_key,
            correlation_id=order.correlation_id,
        )

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        installation_id = await self._resolve_installation_id(
            canonical_service_point_id=order.service_point_id,
            override=external_service_point_id,
        )
        payload: JsonDict = {
            "CanonicalWorkOrderId": order.id,
            "ExternalWorkOrderId": order.external_work_order_id,
            "InstallationId": installation_id,
            "WorkType": order.work_type,
            "Status": order.status.value,
            "Priority": int(order.priority),
            "MeterSerial": order.meter_serial,
            "AssignedCrew": order.assigned_crew,
            "CreatedAtUtc": order.created_at_utc.isoformat(),
        }
        return await self._sync_entity(
            entity_type=GemEntityType.WORK_ORDER,
            canonical_id=order.id,
            source_ref_type=DeliverySourceRefType.WORK_ORDER,
            endpoint_path="/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders",
            payload=payload,
            idempotency_key=idempotency_key,
            correlation_id=order.correlation_id,
        )

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        if hes_binding is not None and hes_binding.meter_serial != asset.meter_serial:
            return Result.fail(
                ValidationError(
                    code="HES_BINDING_SERIAL_MISMATCH",
                    message=(
                        f"MeterHesBinding serial '{hes_binding.meter_serial}' does not match "
                        f"MeterAsset serial '{asset.meter_serial}'."
                    ),
                    remediation_hint="Resolve the MeterHesBinding for the exact asset.meter_serial.",
                )
            )
        installation_id = await self._resolve_installation_id(
            canonical_service_point_id=asset.service_point_code,
            override=external_service_point_id,
        )
        payload: JsonDict = {
            "MeterSerial": asset.meter_serial,
            "InstallationId": installation_id,
            "Manufacturer": asset.manufacturer,
            "ModelCode": asset.model_code,
            "Multiplier": str(asset.multiplier),
            "RegisterDigits": asset.register_digits,
            "LifecycleStatus": asset.lifecycle_status.value,
            "EffectiveFromUtc": asset.effective_from_utc.isoformat(),
        }
        if hes_binding is not None:
            payload["HesVendor"] = hes_binding.hes_vendor
            payload["HesDeviceId"] = hes_binding.hes_device_id
        # GEM METER_ASSET is keyed by the stable meter_serial (shared across SCD-2 versions);
        # the SAP Equipment ID lives only in the GEM crosswalk, never on the canonical row.
        return await self._sync_entity(
            entity_type=GemEntityType.METER_ASSET,
            canonical_id=asset.meter_serial,
            source_ref_type=DeliverySourceRefType.METER_ASSET,
            endpoint_path="/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices",
            payload=payload,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )
