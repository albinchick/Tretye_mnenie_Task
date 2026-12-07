"""Kafka transport adapter."""
import json
import logging
import os
import signal

from kafka import KafkaConsumer, KafkaProducer
from kafka.consumer.subscription_state import ConsumerRebalanceListener
from kafka.structs import OffsetAndMetadata, TopicPartition

from .config import SETTINGS
from .engine import QueueEngine

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger(__name__)


class ReplayFromBeginning(ConsumerRebalanceListener):
    """The process keeps state only in RAM, so every assignment replays its log."""
    def __init__(self, consumer: KafkaConsumer):
        self.consumer = consumer

    def on_partitions_assigned(self, partitions):
        if partitions:
            self.consumer.seek_to_beginning(*partitions)

    def on_partitions_revoked(self, partitions):
        pass


def main() -> None:
    brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    consumer = KafkaConsumer(bootstrap_servers=brokers,
        group_id="virtual-queue-v1", enable_auto_commit=False,
        auto_offset_reset="earliest", max_poll_records=100)
    consumer.subscribe(["telemetry.v1"], listener=ReplayFromBeginning(consumer))
    producer = KafkaProducer(bootstrap_servers=brokers,
        key_serializer=lambda x: x.encode(), value_serializer=lambda x: json.dumps(x).encode(),
        acks="all", enable_idempotence=True, retries=10)
    engine = QueueEngine(SETTINGS)
    running = True
    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while running:
            for record in consumer:
                offsets = {TopicPartition(record.topic, record.partition):
                           OffsetAndMetadata(record.offset + 1, "")}
                try:
                    queues, decisions = engine.ingest(json.loads(record.value))
                    for message in queues:
                        producer.send("queue.v1", key=message["station_uuid"], value=message)
                    for message in decisions:
                        producer.send("decision.v1", key=message["unit_uuid"], value=message)
                    producer.flush()
                    # At-least-once: outputs are acknowledged before input offset commit.
                    consumer.commit(offsets=offsets)
                except (KeyError, TypeError, ValueError) as exc:
                    log.exception("invalid telemetry at %s: %s", record.offset, exc)
                    # Poison records must not block the partition forever.
                    consumer.commit(offsets=offsets)
                if not running:
                    break
    finally:
        producer.flush()
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
