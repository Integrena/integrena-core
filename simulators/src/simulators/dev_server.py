"""Unified local ASGI simulator server hosting HES, MDM, SAP IS-U, and OMS endpoints.

Run locally via ``pnpm dev`` (or ``pnpm --filter @integrena/sims dev``, default ``http://127.0.0.1:9100``).
Strictly non-production tooling; never imported by production runtime modules.
"""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from canonical import IdPrefix
from seedwork import JsonDict, JsonValue, generate_id
from simulators.itron_sim import create_itron_simulator_app
from simulators.landis_sim import create_landis_simulator_app
from simulators.mdm_sap_sim import create_mdm_sap_oms_simulator_app
from simulators.siemens_sim import create_siemens_simulator_app
from simulators.zonos_sim import create_zonos_simulator_app

_ITRON_EE_SOAP_ACK_TEMPLATE = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" '
    'xmlns:ms="http://www.multispeak.org/Version_4.1_Release">'
    "<soapenv:Body>"
    "<ms:InitiateMeterReadingsResponse>"
    "<ms:TransactionID>{ack_id}</ms:TransactionID>"
    "<ms:Status>ACCEPTED</ms:Status>"
    "</ms:InitiateMeterReadingsResponse>"
    "</soapenv:Body>"
    "</soapenv:Envelope>"
)


def _sample_discoverable_entities() -> list[JsonDict]:
    return [
        {
            "name": "MeterAssets",
            "canonical_entity_type": "METER_ASSET",
            "primary_key": "meter_serial",
            "description": "Utility smart meter fleet registry with HES routing & OBIS multiplier metadata.",
            "fields": [
                {"name": "meter_serial", "type": "string", "nullable": False},
                {"name": "service_point_id", "type": "string", "nullable": False},
                {"name": "hes_vendor", "type": "string", "nullable": False},
                {"name": "hes_endpoint_key", "type": "string", "nullable": False},
                {"name": "meter_timezone", "type": "string", "nullable": False},
                {"name": "ct_pt_multiplier", "type": "number", "nullable": False},
                {"name": "feeder_id", "type": "string", "nullable": True},
                {"name": "transformer_id", "type": "string", "nullable": True},
            ],
        },
        {
            "name": "ServiceOrders",
            "canonical_entity_type": "SERVICE_ORDER",
            "primary_key": "external_order_id",
            "description": "CIS/ERP connect, disconnect, and meter-exchange service orders.",
            "fields": [
                {"name": "external_order_id", "type": "string", "nullable": False},
                {"name": "service_point_id", "type": "string", "nullable": False},
                {"name": "order_type", "type": "string", "nullable": False},
                {"name": "status", "type": "string", "nullable": False},
                {"name": "meter_serial", "type": "string", "nullable": True},
                {"name": "premise_id", "type": "string", "nullable": True},
            ],
        },
        {
            "name": "WorkOrders",
            "canonical_entity_type": "WORK_ORDER",
            "primary_key": "external_work_order_id",
            "description": "Field crew inspection, repair, and replacement work orders.",
            "fields": [
                {"name": "external_work_order_id", "type": "string", "nullable": False},
                {"name": "service_point_id", "type": "string", "nullable": False},
                {"name": "work_type", "type": "string", "nullable": False},
                {"name": "status", "type": "string", "nullable": False},
                {"name": "priority", "type": "integer", "nullable": False},
                {"name": "meter_serial", "type": "string", "nullable": True},
                {"name": "assigned_crew", "type": "string", "nullable": True},
            ],
        },
    ]


def _sample_records_for_entity(entity_name: str) -> list[JsonDict]:
    now_iso = datetime.now(UTC).isoformat()
    norm = entity_name.strip().lower()
    if norm in ("meterassets", "meter_assets", "meters"):
        return [
            {
                "meter_serial": "LG-900201",
                "service_point_id": "SP-NORTH-201",
                "hes_vendor": "landis_gyr",
                "hes_endpoint_key": "lg-west-01",
                "meter_timezone": "America/Chicago",
                "ct_pt_multiplier": 1.0,
                "feeder_id": "FDR-WEST-09",
                "transformer_id": "TX-WEST-901",
                "updated_at_utc": now_iso,
            },
            {
                "meter_serial": "ITR-900202",
                "service_point_id": "SP-EAST-202",
                "hes_vendor": "itron",
                "hes_endpoint_key": "itron-east-01",
                "meter_timezone": "America/New_York",
                "ct_pt_multiplier": 2.0,
                "feeder_id": "FDR-EAST-12",
                "transformer_id": "TX-EAST-204",
                "updated_at_utc": now_iso,
            },
            {
                "meter_serial": "ZON-900203",
                "service_point_id": "SP-SOUTH-203",
                "hes_vendor": "zonos",
                "hes_endpoint_key": "zonos-south-01",
                "meter_timezone": "America/Chicago",
                "ct_pt_multiplier": 1.0,
                "feeder_id": "FDR-SOUTH-04",
                "transformer_id": "TX-SOUTH-104",
                "updated_at_utc": now_iso,
            },
        ]
    if norm in ("serviceorders", "service_orders"):
        return [
            {
                "external_order_id": "CIS-SO-SIM-9001",
                "service_point_id": "SP-NORTH-201",
                "order_type": "REMOTE_CONNECT",
                "status": "VALIDATED",
                "meter_serial": "LG-900201",
                "premise_id": "PREM-201",
                "requested_at_utc": now_iso,
                "updated_at_utc": now_iso,
            },
            {
                "external_order_id": "CIS-SO-SIM-9002",
                "service_point_id": "SP-EAST-202",
                "order_type": "METER_SWAP",
                "status": "RECEIVED",
                "meter_serial": "ITR-900202",
                "premise_id": "PREM-202",
                "requested_at_utc": now_iso,
                "updated_at_utc": now_iso,
            },
        ]
    if norm in ("workorders", "work_orders"):
        return [
            {
                "external_work_order_id": "SAP-WO-SIM-8001",
                "service_point_id": "SP-NORTH-201",
                "work_type": "METER_INSPECTION",
                "status": "DISPATCHED",
                "priority": 2,
                "meter_serial": "LG-900201",
                "premise_id": "PREM-201",
                "assigned_crew": "CREW-NORTH-03",
                "created_at_utc": now_iso,
                "updated_at_utc": now_iso,
            }
        ]
    return []


def create_local_simulators_app() -> FastAPI:
    """Mount all utility HES, MDM, SAP IS-U, and OMS simulators onto one local ASGI server."""
    app = FastAPI(title="Integrena Local Utility Simulators", version="1.0.0")

    landis_app, _ = create_landis_simulator_app()
    itron_app, _ = create_itron_simulator_app()
    zonos_app, _ = create_zonos_simulator_app()
    siemens_app, _ = create_siemens_simulator_app()
    enterprise_app, _ = create_mdm_sap_oms_simulator_app()

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(
            {
                "status": "ok",
                "simulators": [
                    "landis_gyr",
                    "itron",
                    "zonos",
                    "siemens",
                    "oracle_mdm",
                    "itron_ee",
                    "sap_isu",
                    "oms",
                ],
            }
        )

    @app.post("/enterprise/mdm/itron-ee/soap")
    async def itron_ee_soap_ack(_request: Request) -> Response:
        ack_id = f"ITRON-EE-ACK-{generate_id(IdPrefix.DELIVERY_LEDGER)[-8:]}"
        xml_body = _ITRON_EE_SOAP_ACK_TEMPLATE.format(ack_id=ack_id)
        return Response(content=xml_body, status_code=200, media_type="text/xml; charset=utf-8")

    @app.get("/discovery/entities")
    @app.get("/enterprise/discovery/entities")
    async def discover_entities() -> JSONResponse:
        entities: list[JsonValue] = list(_sample_discoverable_entities())
        return JSONResponse({"entities": entities})

    @app.get("/discovery/entities/{entity_name}")
    @app.get("/enterprise/discovery/entities/{entity_name}")
    async def fetch_entity_records(entity_name: str, cursor: str | None = None) -> JSONResponse:
        records = _sample_records_for_entity(entity_name)
        next_cursor = datetime.now(UTC).isoformat()
        payload: dict[str, object] = {
            "entity": entity_name,
            "previous_cursor": cursor,
            "next_cursor": next_cursor,
            "has_more": False,
            "records": records,
        }
        return JSONResponse(payload)

    app.mount("/hes/landis-gyr", landis_app)
    app.mount("/hes/itron", itron_app)
    app.mount("/hes/zonos", zonos_app)
    app.mount("/hes/siemens", siemens_app)
    app.mount("/enterprise", enterprise_app)
    return app
