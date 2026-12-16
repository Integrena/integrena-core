"""Pure unit tests (zero mocks) for platform/webhooks domain models & event routing."""

from __future__ import annotations

from dataclasses import replace

import pytest

from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
    resolve_event_discriminator,
)


@pytest.mark.unit
def test_resolve_event_discriminator_follows_three_tier_precedence() -> None:
    assert (
        resolve_event_discriminator(
            headers={"X-Event-Type": "device.command_requested"},
            parsed_body={"event_type": "ignored.body"},
            query_params={"event": "ignored.query"},
        )
        == "device.command_requested"
    )
    assert (
        resolve_event_discriminator(
            headers={},
            parsed_body={"action": "partner.command.result"},
            query_params={"event": "ignored.query"},
        )
        == "partner.command.result"
    )
    assert (
        resolve_event_discriminator(
            headers={},
            parsed_body={},
            query_params={"event": "account.updated"},
        )
        == "account.updated"
    )
    assert resolve_event_discriminator(headers={}, parsed_body=None, query_params={}) is None


@pytest.mark.unit
def test_webhook_endpoint_matches_explicit_route_over_wildcard() -> None:
    endpoint = WebhookEndpoint.create(
        endpoint_slug="partner-erp",
        name="Partner ERP Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="partner_erp_secret_v1",
        bound_connection_id="ig_con_erp",
    ).unwrap()
    assert endpoint.ingress_path == "/api/v1/ingress/partner-erp"

    wildcard = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_records",
        priority=10,
    ).unwrap()
    cmd_route = WebhookEventRoute.create(
        endpoint_id=endpoint.id,
        event_pattern="device.command_requested",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="platform.CommandBatchWorkflow",
        priority=10,
    ).unwrap()
    populated = replace(endpoint, event_routes=(wildcard, cmd_route))

    matched_cmd = populated.match_route("device.command_requested")
    matched_fallback = populated.match_route("record.updated")
    assert matched_cmd is not None and matched_cmd.id == cmd_route.id
    assert matched_fallback is not None and matched_fallback.id == wildcard.id


@pytest.mark.unit
def test_webhook_endpoint_rotates_secret_preserving_secondary_ref() -> None:
    endpoint = WebhookEndpoint.create(
        endpoint_slug="partner-erp",
        name="Partner ERP Ingress",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="partner_erp_secret_v1",
    ).unwrap()
    rotated = endpoint.rotate_secret("partner_erp_secret_v2").unwrap()
    assert rotated.primary_secret_ref == "partner_erp_secret_v2"
    assert rotated.secondary_secret_ref == "partner_erp_secret_v1"
    assert rotated.secret_rotated_at_utc is not None


@pytest.mark.unit
def test_webhook_event_route_enforces_data_vs_command_dispatch_invariants() -> None:
    bad_data = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="account.updated",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="platform.CommandBatchWorkflow",
    )
    bad_cmd = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="device.command_requested",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    )
    bad_signal = WebhookEventRoute.create(
        endpoint_id="ig_whk_1",
        event_pattern="partner.command.result",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="partner_command_result",
        correlation_key_path=None,
    )
    assert bad_data.is_err and bad_data.unwrap_err().code == "INVALID_DATA_ROUTE_DISPATCH"
    assert bad_cmd.is_err and bad_cmd.unwrap_err().code == "INVALID_COMMAND_ROUTE_DISPATCH"
    assert bad_signal.is_err and bad_signal.unwrap_err().code == "INVALID_CORRELATION_KEY_PATH"


@pytest.mark.unit
def test_webhook_endpoint_enforces_mtls_subject_and_explicit_case_insensitive_priority() -> None:
    missing_mtls = WebhookEndpoint.create(
        endpoint_slug="mtls-partner",
        name="mTLS Partner",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
    )
    assert missing_mtls.is_err and missing_mtls.unwrap_err().code == "MISSING_MTLS_SUBJECT"

    mtls_ep = WebhookEndpoint.create(
        endpoint_slug="mtls-partner",
        name="mTLS Partner",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=partner.example.internal",
        bound_connection_id="ig_con_1",
    ).unwrap()
    assert mtls_ep.rotate_secret("some_secret").unwrap_err().code == "SECRET_ROTATION_NOT_SUPPORTED"

    cleared = mtls_ep.with_updates(bound_connection_id=None).unwrap()
    assert cleared.bound_connection_id is None

    wildcard = WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
        priority=1,
    ).unwrap()
    explicit = WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="Device.Command_Requested",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="platform.CommandBatchWorkflow",
        priority=500,
    ).unwrap()
    assert explicit.event_pattern == "device.command_requested"
    populated = replace(mtls_ep, event_routes=(wildcard, explicit))
    matched = populated.match_route("DEVICE.COMMAND_REQUESTED")
    assert matched is not None and matched.id == explicit.id

    hmac_ep = WebhookEndpoint.create(
        endpoint_slug="hmac-partner",
        name="HMAC Partner",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
    ).unwrap()
    assert hmac_ep.rotate_secret("sec_v1").unwrap_err().code == "UNCHANGED_SECRET_REF"


@pytest.mark.unit
def test_webhook_endpoint_with_updates_clears_stale_secrets_on_strategy_switch() -> None:
    hmac_ep = WebhookEndpoint.create(
        endpoint_slug="switch-ep",
        name="Switch Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
    ).unwrap()
    rotated = hmac_ep.rotate_secret("sec_v2").unwrap()
    assert rotated.secondary_secret_ref == "sec_v1"

    switched = rotated.with_updates(
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=partner.example.internal",
    ).unwrap()
    assert switched.primary_secret_ref is None
    assert switched.secondary_secret_ref is None
    assert switched.secret_rotated_at_utc is None
    assert switched.allowed_mtls_subject == "CN=partner.example.internal"


@pytest.mark.unit
def test_inactive_webhook_endpoint_never_matches_routes() -> None:
    ep = WebhookEndpoint.create(
        endpoint_slug="disabled-ep",
        name="Disabled Endpoint",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec_v1",
        is_active=False,
    ).unwrap()
    route = WebhookEventRoute.create(
        endpoint_id=ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).unwrap()
    assert replace(ep, event_routes=(route,)).match_route("account.updated") is None


@pytest.mark.unit
def test_webhook_model_validation_rejects_invalid_inputs() -> None:
    assert WebhookEndpoint.create(
        endpoint_slug="BAD SLUG!",
        name="Bad",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec",
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="good-slug",
        name="   ",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="sec",
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="good-slug",
        name="No Secret",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref=None,
    ).is_err
    assert WebhookEndpoint.create(
        endpoint_slug="mtls-bad",
        name="mTLS Missing Subject",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject=None,
    ).is_err
    mtls_ep = WebhookEndpoint.create(
        endpoint_slug="mtls-ok",
        name="mTLS OK",
        verification_strategy=VerificationStrategy.MUTUAL_TLS,
        allowed_mtls_subject="CN=ok.local",
    ).unwrap()
    assert mtls_ep.rotate_secret("new_sec").unwrap_err().code == "SECRET_ROTATION_NOT_SUPPORTED"
    assert (
        mtls_ep.with_updates(
            verification_strategy=VerificationStrategy.SHARED_HEADER_SECRET,
            primary_secret_ref="api_key_v1",
        )
        .unwrap()
        .allowed_mtls_subject
        is None
    )

    assert WebhookEventRoute.create(
        endpoint_id=" ",
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern=" ",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
        target_ref="platform.CommandBatchWorkflow",
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.COMMAND,
        dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
        target_ref="sig",
        correlation_key_path=None,
    ).is_err
    assert WebhookEventRoute.create(
        endpoint_id=mtls_ep.id,
        event_pattern="*",
        payload_semantic=PayloadSemantic.DATA,
        dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
        target_ref="ig_ent_1",
        priority=-5,
    ).is_err
