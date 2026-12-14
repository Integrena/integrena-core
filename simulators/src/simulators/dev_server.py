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
            "name": "Consumers",
            "canonical_entity_type": "CONSUMER",
            "primary_key": "account_number",
            "description": "Authoritative customer and billing account master directory.",
            "fields": [
                {"name": "account_number", "field_type": "string", "nullable": False},
                {"name": "full_name", "field_type": "string", "nullable": False},
                {"name": "consumer_type", "field_type": "string", "nullable": False},
                {"name": "email", "field_type": "string", "nullable": True},
                {"name": "phone", "field_type": "string", "nullable": True},
                {"name": "billing_cycle", "field_type": "string", "nullable": True},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        {
            "name": "Premises",
            "canonical_entity_type": "PREMISE",
            "primary_key": "premise_code",
            "description": "Physical service premises and geographic location directory.",
            "fields": [
                {"name": "premise_code", "field_type": "string", "nullable": False},
                {"name": "street_address", "field_type": "string", "nullable": True},
                {"name": "city", "field_type": "string", "nullable": True},
                {"name": "state_region", "field_type": "string", "nullable": True},
                {"name": "postal_code", "field_type": "string", "nullable": True},
                {"name": "premise_type", "field_type": "string", "nullable": True},
            ],
        },
        {
            "name": "ServicePoints",
            "canonical_entity_type": "SERVICE_POINT",
            "primary_key": "service_point_code",
            "description": "Physical utility delivery points linking Premises and Consumer accounts.",
            "fields": [
                {"name": "service_point_code", "field_type": "string", "nullable": False},
                {"name": "premise_code", "field_type": "string", "nullable": True},
                {"name": "account_number", "field_type": "string", "nullable": True},
                {"name": "commodity_type", "field_type": "string", "nullable": False},
                {"name": "voltage_level", "field_type": "string", "nullable": True},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        {
            "name": "MeterAssets",
            "canonical_entity_type": "METER_ASSET",
            "primary_key": "meter_serial",
            "description": "Authoritative meter hardware registry (SCD Type-2) with CT/PT & timezone specs.",
            "fields": [
                {"name": "meter_serial", "field_type": "string", "nullable": False},
                {"name": "service_point_code", "field_type": "string", "nullable": True},
                {"name": "manufacturer", "field_type": "string", "nullable": True},
                {"name": "model_code", "field_type": "string", "nullable": True},
                {"name": "iana_timezone", "field_type": "string", "nullable": False},
                {"name": "multiplier", "field_type": "number", "nullable": False},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        {
            "name": "ServiceOrders",
            "canonical_entity_type": "SERVICE_ORDER",
            "primary_key": "external_order_id",
            "description": "CIS/ERP connect, disconnect, and meter-exchange service orders.",
            "fields": [
                {"name": "external_order_id", "field_type": "string", "nullable": False},
                {"name": "service_point_id", "field_type": "string", "nullable": False},
                {"name": "order_type", "field_type": "string", "nullable": False},
                {"name": "status", "field_type": "string", "nullable": False},
                {"name": "meter_serial", "field_type": "string", "nullable": True},
                {"name": "premise_id", "field_type": "string", "nullable": True},
            ],
        },
        {
            "name": "WorkOrders",
            "canonical_entity_type": "WORK_ORDER",
            "primary_key": "external_work_order_id",
            "description": "Field crew inspection, repair, and replacement work orders.",
            "fields": [
                {"name": "external_work_order_id", "field_type": "string", "nullable": False},
                {"name": "service_point_id", "field_type": "string", "nullable": False},
                {"name": "work_type", "field_type": "string", "nullable": False},
                {"name": "status", "field_type": "string", "nullable": False},
                {"name": "priority", "field_type": "integer", "nullable": False},
                {"name": "meter_serial", "field_type": "string", "nullable": True},
                {"name": "assigned_crew", "field_type": "string", "nullable": True},
            ],
        },
        {
            "name": "MeterHesBindings",
            "canonical_entity_type": "METER_HES_BINDING",
            "primary_key": "meter_serial",
            "description": "Active Head-End System device routing bindings per meter serial.",
            "fields": [
                {"name": "meter_serial", "field_type": "string", "nullable": False},
                {"name": "hes_vendor", "field_type": "string", "nullable": False},
                {"name": "hes_endpoint_key", "field_type": "string", "nullable": False},
                {"name": "hes_device_id", "field_type": "string", "nullable": False},
                {"name": "protocol", "field_type": "string", "nullable": False},
            ],
        },
        {
            "name": "GridTopology",
            "canonical_entity_type": "GRID_TOPOLOGY",
            "primary_key": "service_point_code",
            "description": "Electrical distribution feeder, substation, and transformer hierarchy.",
            "fields": [
                {"name": "service_point_code", "field_type": "string", "nullable": False},
                {"name": "substation_id", "field_type": "string", "nullable": True},
                {"name": "feeder_id", "field_type": "string", "nullable": True},
                {"name": "transformer_id", "field_type": "string", "nullable": True},
                {"name": "phase_configuration", "field_type": "string", "nullable": True},
            ],
        },
    ]


def _sample_records_for_entity(entity_name: str) -> list[JsonDict]:
    now_iso = datetime.now(UTC).isoformat()
    norm = entity_name.strip().lower()
    if norm in ("consumers", "consumer"):
        return [
            {
                "account_number": "ACCT-900201",
                "full_name": "Clara Morales",
                "consumer_type": "RESIDENTIAL",
                "email": "clara.morales@example-utility.test",
                "phone": "+1-512-555-0201",
                "billing_cycle": "CYCLE-01",
                "lifecycle_status": "ACTIVE",
            },
            {
                "account_number": "ACCT-900202",
                "full_name": "Northside Manufacturing LLC",
                "consumer_type": "COMMERCIAL",
                "email": "facilities@northside-mfg.test",
                "phone": "+1-512-555-0202",
                "billing_cycle": "CYCLE-02",
                "lifecycle_status": "ACTIVE",
            },
        ]
    if norm in ("premises", "premise"):
        return [
            {
                "premise_code": "PREM-NORTH-201",
                "street_address": "410 Oakridge Blvd",
                "city": "Austin",
                "state_region": "TX",
                "postal_code": "78758",
                "premise_type": "RESIDENTIAL",
            },
            {
                "premise_code": "PREM-EAST-202",
                "street_address": "1820 Industrial Pkwy",
                "city": "Austin",
                "state_region": "TX",
                "postal_code": "78724",
                "premise_type": "COMMERCIAL",
            },
        ]
    if norm in ("servicepoints", "service_points", "servicepoint"):
        return [
            {
                "service_point_code": "SP-NORTH-201",
                "premise_code": "PREM-NORTH-201",
                "account_number": "ACCT-900201",
                "commodity_type": "ELECTRIC",
                "voltage_level": "240V",
                "lifecycle_status": "ENERGIZED",
            },
            {
                "service_point_code": "SP-EAST-202",
                "premise_code": "PREM-EAST-202",
                "account_number": "ACCT-900202",
                "commodity_type": "ELECTRIC",
                "voltage_level": "480V",
                "lifecycle_status": "ENERGIZED",
            },
        ]
    if norm in ("meterassets", "meter_assets", "meters"):
        return [
            {
                "meter_serial": "LG-900201",
                "service_point_code": "SP-NORTH-201",
                "manufacturer": "Landis+Gyr",
                "model_code": "E650-S4x",
                "iana_timezone": "America/Chicago",
                "multiplier": 1.0,
                "lifecycle_status": "ENERGIZED",
                "updated_at_utc": now_iso,
            },
            {
                "meter_serial": "ITR-900202",
                "service_point_code": "SP-EAST-202",
                "manufacturer": "Itron",
                "model_code": "OpenWay-Riva",
                "iana_timezone": "America/New_York",
                "multiplier": 2.0,
                "lifecycle_status": "ENERGIZED",
                "updated_at_utc": now_iso,
            },
        ]
    if norm in ("meterhesbindings", "meter_hes_bindings"):
        return [
            {
                "meter_serial": "LG-900201",
                "hes_vendor": "landis_gyr",
                "hes_endpoint_key": "lg-north-hes",
                "hes_device_id": "LG-DEV-900201",
                "protocol": "SFTP",
            },
            {
                "meter_serial": "ITR-900202",
                "hes_vendor": "itron",
                "hes_endpoint_key": "itron-west-hes",
                "hes_device_id": "ITR-DEV-900202",
                "protocol": "SOAP",
            },
        ]
    if norm in ("gridtopology", "grid_topology"):
        return [
            {
                "service_point_code": "SP-NORTH-201",
                "substation_id": "SUB-NORTH-01",
                "feeder_id": "FDR-NORTH-12",
                "transformer_id": "TX-401",
                "phase_configuration": "A",
            },
            {
                "service_point_code": "SP-EAST-202",
                "substation_id": "SUB-EAST-03",
                "feeder_id": "FDR-EAST-12",
                "transformer_id": "TX-EAST-204",
                "phase_configuration": "ABC",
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
                "premise_id": "PREM-NORTH-201",
                "requested_at_utc": now_iso,
                "updated_at_utc": now_iso,
            },
            {
                "external_order_id": "CIS-SO-SIM-9002",
                "service_point_id": "SP-EAST-202",
                "order_type": "METER_SWAP",
                "status": "RECEIVED",
                "meter_serial": "ITR-900202",
                "premise_id": "PREM-EAST-202",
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
                "premise_id": "PREM-NORTH-201",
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
