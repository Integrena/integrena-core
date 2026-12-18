"""PostgreSQL 16 nested-SAVEPOINT narrow integration tests for WebhookEndpointRepository."""

from __future__ import annotations

from dataclasses import replace

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    SqlAlchemyConnectionRepository,
)
from energy.entities.models import ConnectionCategory
from webhooks import (
    PayloadSemantic,
    SqlAlchemyWebhookEndpointRepository,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

pytestmark = pytest.mark.narrow_integration


@pytest.mark.asyncio
async def test_webhook_endpoint_routes_round_trip_with_kafka_connection_pg(
    db_session: AsyncSession,
) -> None:
    conn_repo = SqlAlchemyConnectionRepository(db_session)
    wh_repo = SqlAlchemyWebhookEndpointRepository(db_session)

    kafka_conn = ConnectionSpec.create(
        slug="test-kafka-mdm",
        name="Test Kafka MDM Broker",
        category=ConnectionCategory.MESSAGING,
        vendor="kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    saved_conn = (await conn_repo.save_connection(kafka_conn)).unwrap()
    assert saved_conn.protocol is ConnectionProtocol.KAFKA

    endpoint = WebhookEndpoint.create(
        endpoint_slug="test-oracle-mdm",
        name="Test Oracle MDM Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="test_mdm_secret_v1",
        bound_connection_id=saved_conn.id,
    ).unwrap()
    saved_ep = (await wh_repo.save_endpoint(endpoint)).unwrap()

    cmd_route = WebhookEventRoute.create(
        endpoint_id=saved_ep.id,
        event_pattern="meter.remote_disconnect",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="energy.RemoteDisconnectBatchWorkflow",
        priority=10,
    ).unwrap()
    (await wh_repo.save_route(cmd_route)).unwrap()

    loaded = await wh_repo.get_by_slug("test-oracle-mdm")
    assert loaded is not None
    assert loaded.bound_connection_id == saved_conn.id
    assert len(loaded.event_routes) == 1
    assert loaded.match_route("meter.remote_disconnect") is not None

    rotated = loaded.rotate_secret("test_mdm_secret_v2").unwrap()
    saved_rot = (await wh_repo.save_endpoint(rotated)).unwrap()
    assert saved_rot.primary_secret_ref == "test_mdm_secret_v2"
    assert saved_rot.secondary_secret_ref == "test_mdm_secret_v1"

    assert (
        await wh_repo.delete_route(endpoint_id=saved_ep.id, route_id=cmd_route.id)
    ).unwrap() is True
    assert (await wh_repo.delete_endpoint(saved_ep.id)).unwrap() is True


@pytest.mark.asyncio
async def test_webhook_endpoint_repo_conflicts_pg(
    db_session: AsyncSession,
) -> None:
    wh_repo = SqlAlchemyWebhookEndpointRepository(db_session)

    ep1 = WebhookEndpoint.create(
        endpoint_slug="ep-guard-1",
        name="Endpoint Guard 1",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_g1",
    ).unwrap()
    ep2 = WebhookEndpoint.create(
        endpoint_slug="ep-guard-2",
        name="Endpoint Guard 2",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_g2",
    ).unwrap()
    (await wh_repo.save_endpoint(ep1)).unwrap()
    (await wh_repo.save_endpoint(ep2)).unwrap()
    assert await wh_repo.get_by_id(ep1.id) is not None
    assert len(await wh_repo.list_endpoints()) >= 2

    route = WebhookEventRoute.create(
        endpoint_id=ep1.id,
        event_pattern="meter.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_g1",
        priority=10,
    ).unwrap()
    (await wh_repo.save_route(route)).unwrap()
    # Update same route cleanly
    (await wh_repo.save_route(replace(route, priority=25))).unwrap()
    # Cross-endpoint route overwrite blocked
    hijack = await wh_repo.save_route(replace(route, endpoint_id=ep2.id))
    assert hijack.is_err and hijack.unwrap_err().code == "WEBHOOK_ROUTE_ENDPOINT_MISMATCH"
    # Deleting non-existent route/endpoint returns False
    assert (await wh_repo.delete_route(endpoint_id=ep2.id, route_id=route.id)).unwrap() is False
    assert (await wh_repo.delete_endpoint("ig_whk_does_not_exist")).unwrap() is False
