"""Outbound ZONOS HES connector (DBRead profile extraction & device control)."""

from __future__ import annotations

from delivery_ledger import DeliveryExecutorPort
from energy.entities.models import (
    DeliverySourceRefType,
    HesVendor,
)
from energy.workflows.gateways.hes._rest_base import execute_rest_hes_dispatch
from energy.workflows.gateways.ports.outbound import (
    DeviceControlCommand,
    HesDispatchAck,
    HesSliceDispatchSpec,
)
from http_client import HttpClientPort
from http_client.response_parsing import validate_endpoint_url_format
from seedwork import DomainError, JsonDict, Result


class ZonosHesConnector:
    """Stateless outbound REST connector for ZONOS HES DBRead & command endpoints."""

    def __init__(
        self,
        *,
        base_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._base_url = validate_endpoint_url_format(base_url, field_name="base_url")
        self._http = http_client
        self._delivery = delivery_executor

    @property
    def vendor_key(self) -> str:
        return HesVendor.ZONOS.value

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, DomainError]:
        payload: JsonDict = {
            "correlationId": slice_spec.correlation_id,
            "sliceId": slice_spec.slice_id,
            "endpointKey": slice_spec.hes_endpoint_key,
            "meterSerials": list(slice_spec.meter_serials),
            "fromUtc": slice_spec.range_start_utc.isoformat(),
            "toUtc": slice_spec.range_end_utc.isoformat(),
            "callbackUrl": slice_spec.callback_url,
        }
        return await execute_rest_hes_dispatch(
            vendor_key=self.vendor_key,
            endpoint_url=f"{self._base_url}/api/dbread/profiles/extract",
            http_client=self._http,
            delivery_executor=self._delivery,
            idempotency_key=(
                (slice_spec.idempotency_key or "").strip()
                or f"hes:{self.vendor_key}:{slice_spec.slice_id}"
            ),
            source_ref_type=DeliverySourceRefType.EXTRACTION_SLICE,
            source_ref_id=slice_spec.slice_id,
            correlation_id=slice_spec.correlation_id,
            record_count=len(slice_spec.meter_serials),
            payload=payload,
        )

    async def send_device_command(
        self,
        command: DeviceControlCommand,
    ) -> Result[HesDispatchAck, DomainError]:
        payload: JsonDict = {
            "commandId": command.command_id,
            "correlationId": command.correlation_id,
            "meterSerial": command.meter_serial,
            "deviceId": command.hes_device_id,
            "commandType": command.command_type.value,
            "reason": command.reason,
            "requestedAtUtc": command.requested_at_utc.isoformat(),
        }
        return await execute_rest_hes_dispatch(
            vendor_key=self.vendor_key,
            endpoint_url=f"{self._base_url}/api/devices/commands",
            http_client=self._http,
            delivery_executor=self._delivery,
            idempotency_key=(
                (command.idempotency_key or "").strip()
                or f"cmd:{self.vendor_key}:{command.command_id}"
            ),
            source_ref_type=DeliverySourceRefType.DEVICE_COMMAND,
            source_ref_id=command.command_id,
            correlation_id=command.correlation_id,
            record_count=1,
            payload=payload,
        )
