"""Runnable production entrypoint for the hurricane-safe Storm Outage worker bulkhead.

Runs both:
1. High-throughput Kafka micro-batch consumer (``energy.outages.realtime`` + DLQ publisher)
2. Scheduled Temporal escalation sweep worker (``critical`` workload-tier task queue)

Invoked by ``Dockerfile.runtime`` (``ENTRYPOINT ["python", "-m"]``) via:
    python -m energy.storm_worker [--check-config] [--oms-endpoint-url <url>]
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import Mapping, Sequence

import structlog
from temporalio.client import Client

from config import CellEnvironment, CellSettings
from connectors.enterprise import OmsHttpPublisher
from energy.activities import StormEscalationActivities
from energy.storm_worker.processor import StormOutageMicroBatchProcessor
from energy.workers.pools import build_critical_worker
from energy.workers.runtime import (
    DEFAULT_LOCAL_OMS_ENDPOINT,
    WorkerCliOptions,
    build_temporal_connection_config,
    build_worker_dependencies,
    parse_worker_cli_args,
    run_until_shutdown,
    validate_worker_startup_config,
)
from notification import TemporalNotificationDispatchTrigger
from pubsub import (
    KafkaBatchConsumer,
    KafkaConsumerConfig,
    KafkaMessagePublisher,
    KafkaProducerConfig,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
)
from seedwork import DomainError, Result
from temporal import connect_temporal_client

logger = structlog.get_logger(__name__)


def _opt_env(env_map: Mapping[str, str], key: str) -> str | None:
    raw = env_map.get(key, "").strip()
    return raw or None


def build_kafka_security_config(
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaSecurityConfig:
    """Build validated Kafka TLS/mTLS + SASL config from environment variables."""
    env_map = os.environ if environ is None else environ
    default_proto = (
        KafkaSecurityProtocol.PLAINTEXT.value
        if settings.env is CellEnvironment.LOCAL
        else KafkaSecurityProtocol.SSL.value
    )
    raw_proto = env_map.get("INTEGRENA_KAFKA_SECURITY_PROTOCOL", default_proto).strip().upper()
    protocol = KafkaSecurityProtocol(raw_proto or default_proto)

    raw_mech = _opt_env(env_map, "INTEGRENA_KAFKA_SASL_MECHANISM")
    sasl_mechanism = KafkaSaslMechanism(raw_mech.upper()) if raw_mech is not None else None

    return KafkaSecurityConfig(
        protocol=protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=_opt_env(env_map, "INTEGRENA_KAFKA_SASL_USERNAME"),
        sasl_password=_opt_env(env_map, "INTEGRENA_KAFKA_SASL_PASSWORD"),
        ca_file=_opt_env(env_map, "INTEGRENA_KAFKA_CA_FILE"),
        cert_file=_opt_env(env_map, "INTEGRENA_KAFKA_CERT_FILE"),
        key_file=_opt_env(env_map, "INTEGRENA_KAFKA_KEY_FILE"),
    )


def build_kafka_consumer_config(
    settings: CellSettings,
    options: WorkerCliOptions,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaConsumerConfig:
    """Build validated librdkafka consumer config from CellSettings and runtime env."""
    security = build_kafka_security_config(settings, environ=environ)
    return KafkaConsumerConfig(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=options.kafka_consumer_group,
        client_id=f"{settings.utility_id}-storm-outage-worker",
        security=security,
    )


def build_kafka_dlq_producer_config(
    settings: CellSettings,
    security: KafkaSecurityConfig,
) -> KafkaProducerConfig:
    """Build validated librdkafka producer config for fail-closed poison-pill DLQ forwarding."""
    return KafkaProducerConfig(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.utility_id}-storm-outage-dlq",
        security=security,
    )


async def run_storm_outage_worker(
    settings: CellSettings,
    options: WorkerCliOptions,
) -> None:
    """Run Kafka outage micro-batch consumer (+ DLQ) and Temporal escalation sweep worker."""
    oms_url = options.oms_endpoint_url
    if oms_url is None:
        if settings.env is CellEnvironment.LOCAL:
            oms_url = DEFAULT_LOCAL_OMS_ENDPOINT
        else:
            raise ValueError(
                "INTEGRENA_OMS_ENDPOINT_URL (or --oms-endpoint-url) is required for non-local "
                "storm-outage-worker execution."
            )

    deps = build_worker_dependencies(settings)
    dlq_publisher: KafkaMessagePublisher | None = None
    try:
        oms_publisher = OmsHttpPublisher(
            endpoint_url=oms_url,
            http_client=deps.http_client,
            delivery_executor=deps.delivery_executor,
        )
        processor = StormOutageMicroBatchProcessor(
            meter_asset_repo=deps.meter_asset_repo,
            outage_repo=deps.outage_repo,
            oms_publisher=oms_publisher,
        )
        consumer_config = build_kafka_consumer_config(settings, options)
        dlq_publisher = KafkaMessagePublisher(
            build_kafka_dlq_producer_config(settings, consumer_config.security)
        )
        consumer = KafkaBatchConsumer(
            consumer_config,
            source_uri=f"kafka://{options.kafka_outage_topic}",
            handler=processor.handle_batch,
            dlq_publisher=dlq_publisher,
        )

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async with contextlib.AsyncExitStack() as stack:
                if options.enable_critical_worker:
                    temporal_client = await connect_temporal_client(
                        build_temporal_connection_config(
                            settings,
                            identity=f"{settings.utility_id}-storm-critical-client",
                        )
                    )

                    async def _resolve_client() -> Result[Client, DomainError]:
                        return Result.ok(temporal_client)

                    notification_trigger = TemporalNotificationDispatchTrigger(
                        client_resolver=_resolve_client,
                    )
                    escalation_activities = StormEscalationActivities(
                        outage_repo=deps.outage_repo,
                        oms_publisher=oms_publisher,
                        notification_trigger=notification_trigger,
                    )
                    escalation_worker = build_critical_worker(
                        client=temporal_client,
                        activity_handlers=(escalation_activities, deps.notification_activities),
                        identity=f"{settings.utility_id}-critical-worker",
                    )
                    await stack.enter_async_context(escalation_worker)

                await consumer.start()
                try:
                    await shutdown_event.wait()
                finally:
                    await consumer.stop()

        await run_until_shutdown(_serve, role_name="storm-outage", settings=settings)
    finally:
        if dlq_publisher is not None:
            await dlq_publisher.close()
        await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m energy.storm_worker``."""
    options = parse_worker_cli_args(argv)
    settings = CellSettings.from_env()
    if options.check_config:
        validate_worker_startup_config(settings)
        consumer_cfg = build_kafka_consumer_config(settings, options)
        build_kafka_dlq_producer_config(settings, consumer_cfg.security)
        logger.info(
            "worker_config_validated",
            role="storm-outage",
            utility_id=settings.utility_id,
            env=settings.env.value,
            kafka_topic=options.kafka_outage_topic,
            consumer_group=options.kafka_consumer_group,
            kafka_protocol=consumer_cfg.security.protocol.value,
            critical_worker_enabled=options.enable_critical_worker,
        )
        return 0
    asyncio.run(run_storm_outage_worker(settings, options))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
