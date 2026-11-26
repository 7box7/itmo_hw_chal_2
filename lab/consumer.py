import json
import logging
import os
import time
from contextlib import closing

from confluent_kafka import Consumer, KafkaException, TopicPartition

from .common import BOOTSTRAP, DLT, EVENTS, GROUP, database, publish, retry_sqlite_busy, sender, shutdown_flag


class PoisonEvent(Exception):
    pass


def save_event(db, worker, event, message):
    db.execute("BEGIN IMMEDIATE")
    try:
        row = db.execute(
            """INSERT INTO sink(event_id, user_id, seq, worker, topic, partition_id, offset_id)
               VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING""",
            (
                event["event_id"], event["user_id"], event["seq"], worker,
                message.topic(), message.partition(), message.offset(),
            ),
        )
        inserted = row.rowcount == 1
        if not inserted:
            db.execute("UPDATE dedup SET count = count + 1 WHERE id = 1")
        db.commit()
        return inserted
    except BaseException:
        db.rollback()
        raise


def handle(db, dlt_producer, worker, delay, message):
    event = json.loads(message.value())
    for attempt in range(1, 4):
        try:
            time.sleep(delay)
            if event["payload"]["poison"]:
                raise PoisonEvent("poison=true")
            return retry_sqlite_busy(save_event, db, worker, event, message)
        except PoisonEvent as exc:
            logging.info("POISON worker=%s %s[%s]@%s attempt=%s/3", worker, message.topic(),
                         message.partition(), message.offset(), attempt)
            reason = str(exc)

    headers = [
        ("error", reason),
        ("source_topic", message.topic()),
        ("source_partition", str(message.partition())),
        ("source_offset", str(message.offset())),
    ]
    delivered = publish(dlt_producer, DLT, message.value(), message.key(), headers)
    if delivered is None:
        raise RuntimeError("DLT delivery failed. The source offset remains pending.")
    logging.info(
        "DLT worker=%s source=%s[%s]@%s destination=%s[%s]@%s", worker, message.topic(),
        message.partition(), message.offset(), DLT, delivered.partition(), delivered.offset(),
    )
    return None


def consume():
    worker = int(os.environ["WORKER_ID"])
    delay = int(os.environ["PROCESSING_DELAY_MS"]) / 1000
    interval = int(os.environ["COMMIT_INTERVAL_MS"]) / 1000
    verbose = os.getenv("COMMIT_LOG") == "1"
    if delay < 0 or interval <= 0:
        raise ValueError("Expected PROCESSING_DELAY_MS >= 0 and COMMIT_INTERVAL_MS > 0")
    stopped = shutdown_flag()
    dlt_producer = sender(f"dlt-{worker}")
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "client.id": f"consumer-{worker}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 1500,
    })
    pending = {}
    seen = set()

    def commit(reason, keys):
        offsets = [TopicPartition(*key, pending[key]) for key in keys if key in pending]
        if not offsets:
            return
        try:
            for offset in client.commit(offsets=offsets, asynchronous=False):
                if offset.error is not None:
                    logging.warning("COMMIT_FAILED worker=%s reason=%s %s", worker, reason, offset)
                else:
                    pending.pop((offset.topic, offset.partition), None)
                    if verbose or reason != "timer":
                        logging.info("COMMIT worker=%s reason=%s %s[%s] next=%s",
                                     worker, reason, offset.topic, offset.partition, offset.offset)
        except KafkaException as exc:
            logging.warning("COMMIT_FAILED worker=%s reason=%s %s", worker, reason, exc)

    def assigned(consumer, partitions):
        seen.clear()
        logging.info("ASSIGNED worker=%s partitions=%s", worker, [p.partition for p in partitions])

    def revoked(consumer, partitions):
        keys = [(p.topic, p.partition) for p in partitions]
        commit("revoke", keys)
        for key in keys:
            pending.pop(key, None)
        logging.info("REVOKED worker=%s partitions=%s", worker, [p.partition for p in partitions])

    def lost(consumer, partitions):
        for part in partitions:
            pending.pop((part.topic, part.partition), None)
        logging.warning("LOST worker=%s partitions=%s", worker, [p.partition for p in partitions])

    client.subscribe([EVENTS], on_assign=assigned, on_revoke=revoked, on_lost=lost)
    deadline = time.monotonic() + interval
    try:
        with closing(database()) as db:
            while not stopped.is_set():
                if time.monotonic() >= deadline:
                    commit("timer", list(pending))
                    deadline = time.monotonic() + interval
                message = client.poll(0.25)
                if message is None:
                    continue
                if message.error() is not None:
                    logging.warning("POLL worker=%s %s", worker, message.error())
                    continue
                key = (message.topic(), message.partition())
                if key not in seen:
                    logging.info("FIRST_READ worker=%s %s[%s] offset=%s", worker, *key, message.offset())
                    seen.add(key)
                inserted = handle(db, dlt_producer, worker, delay, message)
                if inserted is False:
                    logging.info("DEDUP worker=%s %s[%s]@%s", worker, *key, message.offset())
                elif inserted and verbose:
                    logging.info("SINK worker=%s %s[%s]@%s", worker, *key, message.offset())
                pending[key] = message.offset() + 1
    finally:
        commit("shutdown", list(pending))
        client.close()
        dlt_producer.flush(5)
