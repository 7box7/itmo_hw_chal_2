import logging
import time
from contextlib import closing

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .common import BOOTSTRAP, DLT, EVENTS, PARTITIONS, database


def init_topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [
        NewTopic(EVENTS, PARTITIONS, 3, config={"min.insync.replicas": "2"}),
        NewTopic(DLT, PARTITIONS, 3),
    ]
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        try:
            metadata = admin.list_topics(timeout=4)
            if len(metadata.brokers) < 3:
                time.sleep(2)
                continue
            for topic, future in admin.create_topics(topics, request_timeout=10).items():
                try:
                    future.result()
                except KafkaException as exc:
                    if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                        raise
                logging.info("TOPIC_READY %s", topic)

            metadata = admin.list_topics(timeout=4)
            for definition in topics:
                topic = metadata.topics.get(definition.topic)
                if topic is None or topic.error is not None:
                    break
                if len(topic.partitions) != PARTITIONS or any(
                    len(part.replicas) != 3 for part in topic.partitions.values()
                ):
                    raise RuntimeError(f"Unexpected topology for {definition.topic}")
                if any(part.leader < 0 for part in topic.partitions.values()):
                    break
            else:
                return 0
        except KafkaException as exc:
            logging.warning("Waiting for Kafka: %s", exc)
        time.sleep(2)
    raise RuntimeError("Kafka topics did not become ready")


def init_database():
    with closing(database()) as db:
        db.executescript("""
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS generated (
                id INTEGER PRIMARY KEY,
                producer INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                event_id TEXT NOT NULL UNIQUE,
                body TEXT NOT NULL,
                poison INTEGER NOT NULL,
                key_mode TEXT NOT NULL,
                acked INTEGER NOT NULL DEFAULT 0,
                UNIQUE (user_id, seq)
            );
            CREATE INDEX IF NOT EXISTS producer_pending
                ON generated(producer, acked, id);
            CREATE TABLE IF NOT EXISTS sink (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                worker INTEGER NOT NULL,
                topic TEXT NOT NULL,
                partition_id INTEGER NOT NULL,
                offset_id INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dedup (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                count INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO dedup VALUES (1, 0);
        """)
