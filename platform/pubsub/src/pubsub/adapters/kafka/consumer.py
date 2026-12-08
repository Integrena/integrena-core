"""Micro-batch librdkafka (confluent-kafka) consumer with cooperative-sticky rebalance and DLQ."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Sequence

import structlog
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from canonical import DomainError, Result
from pubsub.adapters.kafka._auth import (
    ConfluentConsumerAdapter,
    LibrdkafkaConfigValue,
    LibrdkafkaConsumerProtocol,
    build_librdkafka_security_config,
    parse_librdkafka_message,
)
from pubsub.domain import (
    BrokerScheme,
    ConsumerVerdict,
    KafkaConsumerConfig,
    ReceivedMessage,
    build_dlq_envelope,
)
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    OAuthTokenProviderPort,
)
from pubsub.registry import parse_broker_uri
from pubsub.topics import dlq_topic_for
from security import scrub_string_value

logger = structlog.get_logger(__name__)


class KafkaBatchConsumer(BatchConsumerPort):
    """High-throughput micro-batch librdkafka consumer with manual commit, rebalance-safe seek, and DLQ."""

    def __init__(
        self,
        config: KafkaConsumerConfig,
        *,
        source_uri: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        consumer: LibrdkafkaConsumerProtocol | None = None,
    ) -> None:
        parsed = parse_broker_uri(source_uri)
        if parsed.is_err:
            raise ValueError(parsed.unwrap_err().message)
        scheme, topic = parsed.unwrap()
        if scheme != BrokerScheme.KAFKA.value:
            raise ValueError(
                f"KafkaBatchConsumer only supports 'kafka://' URIs (got '{scheme}://')."
            )
        if config.dlq_destination_uri is not None:
            dlq_parsed = parse_broker_uri(config.dlq_destination_uri)
            if dlq_parsed.is_err:
                raise ValueError(dlq_parsed.unwrap_err().message)
        self._config = config
        self._topic = topic
        self._dlq_uri = config.dlq_destination_uri or f"{scheme}://{dlq_topic_for(topic)}"
        self._handler = handler
        self._dlq_publisher = dlq_publisher
        self._oauth_token_provider = oauth_token_provider
        self._consumer = consumer
        self._owns_consumer = consumer is None
        self._running = False
        self._fatal_error: str | None = None
        self._assigned_partitions: set[tuple[str, int]] = set()
        self._assignment_tracked = False
        self._op_lock = asyncio.Lock()

    def _build_consumer_config(
        self, *, event_loop: asyncio.AbstractEventLoop | None = None
    ) -> dict[str, LibrdkafkaConfigValue]:
        cfg: dict[str, LibrdkafkaConfigValue] = {
            "bootstrap.servers": self._config.bootstrap_servers,
            "client.id": self._config.client_id,
            "group.id": self._config.group_id,
            "auto.offset.reset": self._config.auto_offset_reset,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "partition.assignment.strategy": "cooperative-sticky",
            "session.timeout.ms": self._config.session_timeout_ms,
            "max.poll.interval.ms": self._config.max_poll_interval_ms,
        }
        cfg.update(
            build_librdkafka_security_config(
                self._config.security,
                oauth_token_provider=self._oauth_token_provider,
                event_loop=event_loop,
            )
        )
        return cfg

    def _on_fatal_error(self, message: str) -> None:
        self._fatal_error = message

    def _on_assign(self, partitions: Sequence[TopicPartition]) -> None:
        self._assignment_tracked = True
        for tp in partitions:
            self._assigned_partitions.add((tp.topic, tp.partition))
        logger.info(
            "kafka_consumer_partitions_assigned",
            topic=self._topic,
            group_id=self._config.group_id,
            assigned_count=len(self._assigned_partitions),
        )

    def _on_revoke_or_lost(self, partitions: Sequence[TopicPartition]) -> None:
        self._assignment_tracked = True
        for tp in partitions:
            self._assigned_partitions.discard((tp.topic, tp.partition))
        logger.warning(
            "kafka_consumer_partitions_revoked",
            topic=self._topic,
            group_id=self._config.group_id,
            revoked_count=len(partitions),
            remaining_count=len(self._assigned_partitions),
        )

    def _is_partition_owned(self, topic: str, partition: int) -> bool:
        if not self._assignment_tracked:
            return True
        return (topic, partition) in self._assigned_partitions

    async def start(self) -> None:
        async with self._op_lock:
            if self._running:
                return
            self._fatal_error = None
            loop = asyncio.get_running_loop()

            def _init_and_subscribe() -> LibrdkafkaConsumerProtocol:
                cons = self._consumer
                created = False
                if cons is None:
                    cons = ConfluentConsumerAdapter(
                        self._build_consumer_config(event_loop=loop),
                        on_fatal_error=self._on_fatal_error,
                    )
                    created = True
                try:
                    cons.subscribe(
                        [self._topic],
                        on_assign=self._on_assign,
                        on_revoke=self._on_revoke_or_lost,
                        on_lost=self._on_revoke_or_lost,
                    )
                except Exception:
                    if created:
                        cons.close()
                    raise
                return cons

            self._consumer = await asyncio.to_thread(_init_and_subscribe)
            self._running = True

    async def stop(self) -> None:
        self._running = False
        async with self._op_lock:
            try:
                if self._consumer is not None:
                    await asyncio.to_thread(self._consumer.close)
            finally:
                self._assigned_partitions.clear()
                self._assignment_tracked = False
                if self._owns_consumer:
                    self._consumer = None

    async def health_check(self) -> bool:
        return self._running and self._fatal_error is None

    async def consume_once(self) -> Result[int, DomainError]:
        async with self._op_lock:
            if not self._running or self._consumer is None:
                return Result.fail(
                    DomainError(
                        code="CONSUMER_NOT_STARTED",
                        message="KafkaBatchConsumer must be started before consume_once().",
                        remediation_hint="Call await consumer.start() before consuming micro-batches.",
                        retryable=False,
                    )
                )
            consumer = self._consumer
            wait_seconds = self._config.max_batch_wait_ms / 1000.0
            try:
                raw_messages = await asyncio.to_thread(
                    consumer.consume, self._config.max_batch_size, wait_seconds
                )
            except (KafkaException, OSError, TimeoutError, RuntimeError) as exc:
                safe_err = scrub_string_value(str(exc))
                logger.error("kafka_consumer_poll_failed", topic=self._topic, error=safe_err)
                return Result.fail(
                    DomainError(
                        code="KAFKA_CONSUME_FAILED",
                        message=f"librdkafka consume failed for topic '{self._topic}': {safe_err}",
                        remediation_hint="Verify broker connectivity and consumer group rebalance state.",
                        retryable=True,
                    )
                )

            by_partition: dict[tuple[str, int], list[ReceivedMessage]] = defaultdict(list)
            first_poll_error: DomainError | None = None
            for raw_msg in raw_messages:
                msg_err = raw_msg.error()
                if msg_err is not None:
                    if msg_err.code() == KafkaError._PARTITION_EOF:  # noqa: SLF001  # confluent-kafka C-extension constant name
                        continue
                    if first_poll_error is None:
                        safe_err = scrub_string_value(str(msg_err))
                        logger.error(
                            "kafka_consumer_message_error", topic=self._topic, error=safe_err
                        )
                        first_poll_error = DomainError(
                            code="KAFKA_CONSUME_FAILED",
                            message=f"librdkafka message error on '{self._topic}': {safe_err}",
                            remediation_hint="Inspect broker partition health and ACL permissions.",
                            retryable=True,
                        )
                    continue
                parsed_res = parse_librdkafka_message(raw_msg)
                if parsed_res.is_err:
                    if first_poll_error is None:
                        first_poll_error = parsed_res.unwrap_err()
                    continue
                parsed_msg = parsed_res.unwrap()
                if not self._is_partition_owned(parsed_msg.topic, parsed_msg.partition):
                    continue
                by_partition[(parsed_msg.topic, parsed_msg.partition)].append(parsed_msg)

            if first_poll_error is not None:
                if by_partition:
                    rewind_all = [
                        (tp_key, sorted(msgs, key=lambda m: m.offset))
                        for tp_key, msgs in sorted(by_partition.items())
                    ]
                    await self._rewind_batches(consumer, rewind_all)
                return Result.fail(first_poll_error)

            if not by_partition:
                return Result.ok(0)

            ordered_batches: list[tuple[tuple[str, int], list[ReceivedMessage]]] = []
            flat_messages: list[ReceivedMessage] = []
            for tp_key in sorted(by_partition.keys()):
                msgs = sorted(by_partition[tp_key], key=lambda m: m.offset)
                ordered_batches.append((tp_key, msgs))
                flat_messages.extend(msgs)

            try:
                disposition = await self._handler(flat_messages)
            except asyncio.CancelledError:
                await self._rewind_batches(consumer, ordered_batches)
                raise
            except Exception as exc:  # noqa: BLE001  # Boundary handler error seeks back every owned partition
                safe_err = scrub_string_value(str(exc))
                logger.error(
                    "kafka_batch_handler_unhandled_error",
                    topic=self._topic,
                    batch_size=len(flat_messages),
                    error_type=type(exc).__name__,
                    error=safe_err,
                )
                await self._rewind_batches(consumer, ordered_batches)
                return Result.fail(
                    DomainError(
                        code="BATCH_HANDLER_FAILED",
                        message=f"Micro-batch handler raised unexpected error: {safe_err}",
                        remediation_hint="Offsets were rewound for safe retry; inspect handler logs.",
                        retryable=True,
                    )
                )

            commit_offsets: list[TopicPartition] = []
            seeks: list[TopicPartition] = []
            processed_count = 0
            first_dlq_error: DomainError | None = None

            for (msg_topic, part_id), msgs in ordered_batches:
                if not self._is_partition_owned(msg_topic, part_id):
                    continue
                next_commit_offset: int | None = None
                rewind_offset: int | None = None
                partition_processed = 0
                for msg in msgs:
                    verdict = disposition.verdict_for(msg)
                    if verdict is ConsumerVerdict.NACK:
                        rewind_offset = msg.offset
                        break
                    if verdict is ConsumerVerdict.REJECT:
                        dlq_ok = await self._route_to_dlq(msg)
                        if dlq_ok.is_err:
                            if first_dlq_error is None:
                                first_dlq_error = dlq_ok.unwrap_err()
                            rewind_offset = msg.offset
                            break
                    next_commit_offset = msg.offset + 1
                    partition_processed += 1

                if next_commit_offset is not None and self._is_partition_owned(msg_topic, part_id):
                    commit_offsets.append(TopicPartition(msg_topic, part_id, next_commit_offset))
                    processed_count += partition_processed
                if rewind_offset is not None and self._is_partition_owned(msg_topic, part_id):
                    seeks.append(TopicPartition(msg_topic, part_id, rewind_offset))

            if commit_offsets:
                commit_err, already_rewound = await self._commit_offsets(
                    consumer, commit_offsets=commit_offsets, ordered_batches=ordered_batches
                )
                if commit_err is not None:
                    remaining_seeks = [
                        tp for tp in seeks if (tp.topic, tp.partition) not in already_rewound
                    ]
                    if remaining_seeks:
                        await asyncio.to_thread(self._apply_seeks_safe, consumer, remaining_seeks)
                    return Result.fail(commit_err)

            if seeks:
                await asyncio.to_thread(self._apply_seeks_safe, consumer, seeks)

            if first_dlq_error is not None:
                return Result.fail(first_dlq_error)

            return Result.ok(processed_count)

    async def _commit_offsets(
        self,
        consumer: LibrdkafkaConsumerProtocol,
        *,
        commit_offsets: list[TopicPartition],
        ordered_batches: list[tuple[tuple[str, int], list[ReceivedMessage]]],
    ) -> tuple[DomainError | None, set[tuple[str, int]]]:
        try:
            committed = await asyncio.to_thread(
                consumer.commit, offsets=commit_offsets, asynchronous=False
            )
        except (KafkaException, OSError, TimeoutError, RuntimeError) as exc:
            safe_err = scrub_string_value(str(exc))
            logger.error("kafka_consumer_commit_failed", topic=self._topic, error=safe_err)
            await self._rewind_batches(consumer, ordered_batches)
            rewound_all = {tp_key for tp_key, _ in ordered_batches}
            return (
                DomainError(
                    code="KAFKA_COMMIT_FAILED",
                    message=f"Failed to commit librdkafka offsets for '{self._topic}': {safe_err}",
                    remediation_hint="Consumer offsets were rewound; ensure idempotent downstream processing.",
                    retryable=True,
                ),
                rewound_all,
            )

        failed_tps = [tp for tp in (committed or ()) if tp.error is not None]
        if failed_tps:
            failed_keys = {(tp.topic, tp.partition) for tp in failed_tps}
            err_summary = "; ".join(
                f"{tp.topic}[{tp.partition}]: {scrub_string_value(str(tp.error))}"
                for tp in failed_tps[:3]
            )
            logger.error(
                "kafka_consumer_partial_commit_failed",
                topic=self._topic,
                failed_partitions=len(failed_tps),
                error=err_summary,
            )
            failed_batches = [
                (tp_key, msgs) for tp_key, msgs in ordered_batches if tp_key in failed_keys
            ]
            await self._rewind_batches(consumer, failed_batches)
            return (
                DomainError(
                    code="KAFKA_COMMIT_FAILED",
                    message=f"Partial partition commit failure on '{self._topic}': {err_summary}",
                    remediation_hint="Failed partitions were rewound; verify rebalance state.",
                    retryable=True,
                ),
                failed_keys,
            )
        return (None, set())

    def _apply_seeks_safe(
        self, consumer: LibrdkafkaConsumerProtocol, targets: list[TopicPartition]
    ) -> None:
        for tp in targets:
            if not self._is_partition_owned(tp.topic, tp.partition):
                continue
            try:
                consumer.seek(tp)
            except (KafkaException, RuntimeError, OSError) as exc:
                safe_err = scrub_string_value(str(exc))
                if self._is_partition_owned(tp.topic, tp.partition):
                    logger.error(
                        "kafka_consumer_seek_failed",
                        topic=tp.topic,
                        partition=tp.partition,
                        offset=tp.offset,
                        error=safe_err,
                    )
                else:
                    logger.warning(
                        "kafka_consumer_seek_skipped_after_rebalance",
                        topic=tp.topic,
                        partition=tp.partition,
                        offset=tp.offset,
                        error=safe_err,
                    )

    async def _rewind_batches(
        self,
        consumer: LibrdkafkaConsumerProtocol,
        ordered_batches: list[tuple[tuple[str, int], list[ReceivedMessage]]],
    ) -> None:
        targets = [
            TopicPartition(msg_topic, part_id, msgs[0].offset)
            for (msg_topic, part_id), msgs in ordered_batches
            if self._is_partition_owned(msg_topic, part_id)
        ]
        if targets:
            await asyncio.to_thread(self._apply_seeks_safe, consumer, targets)

    async def _route_to_dlq(self, msg: ReceivedMessage) -> Result[None, DomainError]:
        if self._dlq_publisher is None:
            logger.error(
                "kafka_dlq_publisher_missing_refusing_offset_advance",
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
            )
            return Result.fail(
                DomainError(
                    code="DLQ_PUBLISHER_NOT_CONFIGURED",
                    message=(
                        f"Cannot REJECT message {msg.message_id} without a configured DLQ publisher."
                    ),
                    remediation_hint="Inject dlq_publisher into KafkaBatchConsumer to route poison pills safely.",
                    retryable=False,
                )
            )
        env_res = build_dlq_envelope(msg)
        if env_res.is_err:
            return Result.fail(env_res.unwrap_err())
        try:
            pub_res = await self._dlq_publisher.publish(self._dlq_uri, env_res.unwrap())
        except Exception as exc:  # noqa: BLE001  # Boundary guard for external DLQ publisher plugins
            safe_err = scrub_string_value(str(exc))
            logger.error(
                "kafka_dlq_publish_unhandled_error",
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
                error=safe_err,
            )
            return Result.fail(
                DomainError(
                    code="DLQ_PUBLISH_FAILED",
                    message=f"DLQ publisher raised unexpected error for '{msg.message_id}': {safe_err}",
                    remediation_hint="Inspect DLQ broker health and plugin implementation; offset was not advanced.",
                    retryable=True,
                )
            )
        if pub_res.is_err:
            logger.error(
                "kafka_dlq_publish_failed",
                topic=msg.topic,
                partition=msg.partition,
                offset=msg.offset,
                error_code=pub_res.unwrap_err().code,
            )
            return Result.fail(pub_res.unwrap_err())
        return Result.ok(None)
