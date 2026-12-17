"""Focused SRP HTTP endpoint tests for Canonical Data Explorer catalog, lineage, and filtering."""

from __future__ import annotations

import pytest

from ._data_explorer_fixtures import build_explorer_app


@pytest.mark.unit
async def test_data_explorer_lists_entity_catalog() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        catalog = await client.get("/api/v1/data/entities", headers=headers)
        assert catalog.status_code == 200
        entity_keys = [e["entity_key"] for e in catalog.json()["entities"]]
        assert entity_keys == [
            "consumers",
            "premises",
            "service_points",
            "meter_assets",
            "meter_hes_bindings",
            "grid_topology",
            "service_orders",
            "work_orders",
            "meter_events",
            "device_commands",
            "interval_readings",
        ]


@pytest.mark.unit
async def test_data_explorer_lists_records_for_all_entities() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        for entity_key, pk_field, expected_val in (
            ("consumers", "account_number", "ACCT-100"),
            ("premises", "premise_code", "PREM-100"),
            ("service_points", "service_point_code", "SP-100"),
            ("meter_assets", "meter_serial", "LG-100001"),
            ("meter_hes_bindings", "meter_serial", "LG-100001"),
            ("grid_topology", "service_point_code", "SP-100"),
            ("service_orders", "external_order_id", "CIS-SO-EXP-1"),
            ("work_orders", "external_work_order_id", "SAP-WO-EXP-1"),
            ("meter_events", "external_event_id", "HES-OUT-EXP-1"),
            ("interval_readings", "meter_serial", "LG-100001"),
        ):
            resp = await client.get(f"/api/v1/data/entities/{entity_key}/records", headers=headers)
            assert resp.status_code == 200
            body = resp.json()
            assert body["entity_key"] == entity_key
            assert body["total_count"] >= 1
            assert any(row[pk_field] == expected_val for row in body["rows"])


@pytest.mark.unit
async def test_data_explorer_detail_joins_cim_lineage() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        meter_detail = await client.get(
            "/api/v1/data/entities/meter_assets/records/LG-100001",
            headers=headers,
        )
        assert meter_detail.status_code == 200
        m_body = meter_detail.json()
        assert m_body["lineage"]["service_point_code"] == "SP-100"
        assert m_body["lineage"]["hes_vendor"] == "landis_gyr"
        assert m_body["lineage"]["feeder_id"] == "FDR-10"
        assert m_body["lineage"]["transformer_id"] == "TX-10"

        so_detail = await client.get(
            "/api/v1/data/entities/service_orders/records/CIS-SO-EXP-1",
            headers=headers,
        )
        assert so_detail.status_code == 200
        assert so_detail.json()["lineage"]["deliveries"][0]["status"] == "FAILED"


@pytest.mark.unit
async def test_data_explorer_detail_returns_not_found_for_missing_record() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        missing = await client.get(
            "/api/v1/data/entities/meter_assets/records/DOES-NOT-EXIST",
            headers=headers,
        )
        assert missing.status_code == 404


@pytest.mark.unit
async def test_data_explorer_filters_silver_readings_by_obis_code() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        filtered_miss = await client.get(
            "/api/v1/data/entities/interval_readings/records?obis_code=NO-SUCH-OBIS",
            headers=headers,
        )
        assert filtered_miss.status_code == 200
        assert filtered_miss.json()["total_count"] == 0


@pytest.mark.unit
async def test_data_explorer_reports_orphan_quality_checks() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        orphans = await client.get("/api/v1/data/quality/orphans", headers=headers)
        assert orphans.status_code == 200
        o_body = orphans.json()
        assert o_body["total_orphan_count"] == 2
        checks = {c["check_key"]: c for c in o_body["checks"]}
        assert checks["service_points_missing_premise"]["orphan_count"] == 1
        assert checks["service_points_missing_premise"]["sample_keys"] == ["SP-ORPHAN"]
        assert checks["service_points_missing_consumer"]["orphan_count"] == 1


@pytest.mark.unit
async def test_data_explorer_meter_event_record_detail_links_topology_oms_delivery() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get(
            "/api/v1/data/entities/meter_events/records/HES-OUT-EXP-1",
            headers=headers,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["entity_key"] == "meter_events"
        assert body["data"]["external_event_id"] == "HES-OUT-EXP-1"
        assert body["data"]["event_category"] == "OUTAGE"
        assert body["data"]["details_json"] == {
            "voltage_v": 0.0,
            "phases": ["A", "B"],
            "meta": {"code": "3.26.0.85"},
        }
        assert body["lineage"]["meter_serial"] == "LG-100001"
        assert body["lineage"]["feeder_id"] == "FDR-10"
        assert body["lineage"]["service_point_code"] == "SP-100"
        assert len(body["lineage"]["deliveries"]) == 1
        assert body["lineage"]["deliveries"][0]["id"] == "ig_dlv_exp_oms"
        assert body["lineage"]["deliveries"][0]["target_system"] == "oms"
        assert body["lineage"]["deliveries"][0]["external_ack_id"] == "oms-ack-000001"
        assert body["lineage"]["deliveries"][0]["attempt_count"] == 2
        assert body["lineage"]["deliveries"][0]["request_payload_json"]["clusterRefId"] == "FDR-10"
        assert (
            body["lineage"]["deliveries"][0]["response_payload_json"]["ackId"] == "oms-ack-000001"
        )
        assert body["lineage"]["raw_event"]["correlation_id"] == "batch-out-1"
        assert body["lineage"]["raw_event"]["request_payload_json"]["batchId"] == "batch-out-1"
        assert body["lineage"]["workflow_id"] == "stream-outage_telemetry-batch-out-1"


@pytest.mark.unit
async def test_delivery_detail_endpoint_returns_payloads() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        ok = await client.get("/api/v1/deliveries/ig_dlv_exp_oms", headers=headers)
        assert ok.status_code == 200
        body = ok.json()
        assert body["id"] == "ig_dlv_exp_oms"
        assert body["workflow_id"] == "stream-outage_telemetry-batch-out-1"
        assert body["request_payload_json"]["clusterRefId"] == "FDR-10"
        assert body["response_payload_json"]["ackId"] == "oms-ack-000001"


@pytest.mark.unit
async def test_delivery_detail_endpoint_returns_404_for_missing_entry() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        missing = await client.get("/api/v1/deliveries/ig_dlv_missing", headers=headers)
        assert missing.status_code == 404


@pytest.mark.unit
async def test_data_explorer_meter_events_filters_by_category_severity() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        matched = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=OUTAGE&severity=FEEDER",
            headers=headers,
        )
        assert matched.status_code == 200
        body = matched.json()
        assert body["total_count"] == 1
        assert body["rows"][0]["details_json"] == {
            "voltage_v": 0.0,
            "phases": ["A", "B"],
            "meta": {"code": "3.26.0.85"},
        }

        unmatched = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=TAMPER",
            headers=headers,
        )
        assert unmatched.status_code == 200
        assert unmatched.json()["total_count"] == 0


@pytest.mark.unit
async def test_data_explorer_meter_events_rejects_invalid_enum_filters() -> None:
    harness, _store, client = build_explorer_app()
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        invalid_cat = await client.get(
            "/api/v1/data/entities/meter_events/records?event_category=INVALID",
            headers=headers,
        )
        assert invalid_cat.status_code == 422

        invalid_sev = await client.get(
            "/api/v1/data/entities/meter_events/records?severity=BOGUS",
            headers=headers,
        )
        assert invalid_sev.status_code == 422
