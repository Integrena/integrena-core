"""Kafka transport handler for MDM command callback delivery."""

from __future__ import annotations

from connections import (
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    JsonMessagePublisherPort,
)
from delivery_ledger import DeliveryExecutorPort, DeliveryReceipt
from energy.entities.models import (
    ConnectionCategory,
    DeviceCommandBatch,
)
from energy.workflows.gateways.enterprise.disconnect_commands._shared import (
    execute_kafka_ledger_delivery,
)
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError

_DEFAULT_MDM_CALLBACK_TOPIC = "energy.mdm.command_callbacks"


def _resolve_mdm_kafka_connection(
    all_conns: tuple[ConnectionSpec, ...],
    *,
    source_slug: str,
) -> Result[ConnectionSpec | None, DomainError]:
    all_mdm_kafka = [
        c
        for c in all_conns
        if c.category == ConnectionCategory.MDM.value and c.protocol is ConnectionProtocol.KAFKA
    ]
    active_mdm_kafka = [c for c in all_mdm_kafka if c.status is ConnectionStatus.ACTIVE]
    slug_match = next((c for c in all_mdm_kafka if c.slug == source_slug), None)
    if slug_match is not None:
        if slug_match.status is not ConnectionStatus.ACTIVE:
            return Result.fail(
                ValidationError(
                    code="BROKER_CONNECTION_INACTIVE",
                    message=(
                        f"MDM Kafka connection '{slug_match.slug}' is not ACTIVE "
                        f"(status={slug_match.status.value})."
                    ),
                    remediation_hint=(
                        "Re-activate the MDM Kafka connection before delivering callbacks."
                    ),
                )
            )
        return Result.ok(slug_match)
    if len(active_mdm_kafka) == 1:
        sole_mdm = active_mdm_kafka[0]
        if (
            source_slug
            and sole_mdm.slug != source_slug
            and sole_mdm.vendor.strip().lower() != source_slug
        ):
            return Result.fail(
                ValidationError(
                    code="MDM_KAFKA_CONNECTION_MISMATCH",
                    message=(
                        f"Batch source_system '{source_slug}' does not match active MDM "
                        f"Kafka connection '{sole_mdm.slug}' (vendor='{sole_mdm.vendor}')."
                    ),
                    remediation_hint=(
                        "Configure a dedicated active MDM Kafka connection matching "
                        "source_system before delivering callbacks."
                    ),
                )
            )
        return Result.ok(sole_mdm)
    if len(active_mdm_kafka) > 1:
        return Result.fail(
            ValidationError(
                code="AMBIGUOUS_MDM_KAFKA_CONNECTION",
                message=(
                    "Multiple active MDM Kafka connections exist and none matched "
                    f"source_system '{source_slug}'."
                ),
                remediation_hint=(
                    "Match batch source_system to an explicit MDM Kafka connection slug."
                ),
            )
        )
    if all_mdm_kafka:
        return Result.fail(
            ValidationError(
                code="BROKER_CONNECTION_INACTIVE",
                message=(
                    "Configured MDM Kafka connection(s) are inactive; refusing silent "
                    "fallback to the internal cell bus."
                ),
                remediation_hint=(
                    "Re-activate an MDM Kafka connection to resume callback delivery."
                ),
            )
        )
    return Result.ok(None)


async def deliver_mdm_kafka_callback(
    *,
    kafka_publisher: JsonMessagePublisherPort | None,
    delivery_executor: DeliveryExecutorPort,
    all_conns: tuple[ConnectionSpec, ...],
    source_slug: str,
    batch: DeviceCommandBatch,
    parts: list[tuple[JsonDict, bytes, int]],
    event_kind: str,
    idempotency_key: str,
    correlation_id: str,
) -> Result[DeliveryReceipt, DomainError]:
    """Validate topic/connection and publish MDM callback parts over Kafka."""
    if kafka_publisher is None:
        return Result.fail(
            TransientError(
                code="KAFKA_MDM_CALLBACK_UNAVAILABLE",
                message="Kafka publisher is not configured for MDM command callbacks.",
                remediation_hint="Wire MessagePublisherPort on worker dependencies.",
            )
        )
    conn_res = _resolve_mdm_kafka_connection(all_conns, source_slug=source_slug)
    if conn_res.is_err:
        return Result.fail(conn_res.unwrap_err())
    mdm_kafka_conn = conn_res.unwrap()

    allowed_topics: set[str] = {_DEFAULT_MDM_CALLBACK_TOPIC}
    default_topic = _DEFAULT_MDM_CALLBACK_TOPIC
    if mdm_kafka_conn is not None:
        cfg_topic = mdm_kafka_conn.public_config_json.get("callback_topic")
        if isinstance(cfg_topic, str) and cfg_topic.strip():
            default_topic = cfg_topic.strip()
            allowed_topics.add(default_topic)
        extra_topics = mdm_kafka_conn.public_config_json.get("allowed_callback_topics")
        if isinstance(extra_topics, list):
            allowed_topics.update(
                t.strip() for t in extra_topics if isinstance(t, str) and t.strip()
            )
    topic = (batch.callback_target or "").strip() or default_topic
    if "://" in topic or topic not in allowed_topics:
        return Result.fail(
            ValidationError(
                code="MDM_CALLBACK_TOPIC_NOT_ALLOWED",
                message=f"Kafka callback topic '{topic}' is not allowlisted for MDM callbacks.",
                remediation_hint=(
                    "Use the registered MDM callback_topic or allowlist it on the MDM connection."
                ),
            )
        )

    last_receipt: DeliveryReceipt | None = None
    event_type = f"mdm.command.{event_kind.lower()}"
    for idx, (part_dict, part_bytes, part_count) in enumerate(parts, start=1):
        part_idem = idempotency_key if len(parts) == 1 else f"{idempotency_key}:part:{idx}"
        part_res = await execute_kafka_ledger_delivery(
            kafka_publisher=kafka_publisher,
            delivery_executor=delivery_executor,
            connection=mdm_kafka_conn,
            topic=topic,
            key=batch.external_batch_id,
            event_type=event_type,
            headers={"event_kind": event_kind, "batch_id": batch.id},
            idempotency_key=part_idem,
            target_system=batch.source_system,
            batch_id=batch.id,
            record_count=part_count,
            payload_dict=part_dict,
            payload_bytes=part_bytes,
            correlation_id=correlation_id,
            fallback_ack_id=f"mdm_cb:{batch.id}",
        )
        if part_res.is_err:
            return Result.fail(part_res.unwrap_err())
        last_receipt = part_res.unwrap()
    if last_receipt is None:
        return Result.fail(
            ValidationError(
                code="EMPTY_CALLBACK_PARTS",
                message="No Kafka callback parts were generated for MDM batch delivery.",
                remediation_hint="Ensure callback chunking produces at least one part.",
            )
        )
    return Result.ok(last_receipt)
