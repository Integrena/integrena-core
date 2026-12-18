"""Apache Kafka open wire-protocol adapter subpackage powered by librdkafka (confluent-kafka)."""

from pubsub.adapters.kafka._auth import (
    build_librdkafka_security_config,
    parse_librdkafka_message,
)
from pubsub.adapters.kafka.consumer import KafkaBatchConsumer
from pubsub.adapters.kafka.plugin import KafkaBrokerPlugin
from pubsub.adapters.kafka.publisher import KafkaMessagePublisher

__all__ = [
    "KafkaBatchConsumer",
    "KafkaBrokerPlugin",
    "KafkaMessagePublisher",
    "build_librdkafka_security_config",
    "parse_librdkafka_message",
]
