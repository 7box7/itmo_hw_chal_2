import logging
import os
import random
import signal
import sqlite3
import time
from threading import Event

from confluent_kafka import Producer

EVENTS = "events"
DLT = "events.dlt"
GROUP = "events-processor"
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092,localhost:39092,localhost:49092")
DB_PATH = os.getenv("DB_PATH", "/state/events.sqlite")
PARTITIONS = 3


def shutdown_flag():
    stopped = Event()

    def stop(*_):
        stopped.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    return stopped


def database():
    db = sqlite3.connect(DB_PATH, timeout=1, isolation_level=None)
    db.row_factory = sqlite3.Row
    return db


def retry_sqlite_busy(operation, *args):
    deadline = time.monotonic() + 15
    while True:
        try:
            return operation(*args)
        except sqlite3.OperationalError as exc:
            code = exc.sqlite_errorcode & 0xff
            if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or time.monotonic() >= deadline:
                raise
            time.sleep(random.uniform(0.025, 0.12))


def sender(client_id):
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "murmur2_random",
        "sticky.partitioning.linger.ms": 0,
        "linger.ms": 0,
        "message.timeout.ms": 12000,
    })


def publish(producer, topic, value, key, headers=None):
    # Each service waits for a delivery report before advancing its input.
    result = []

    def delivered(error, message):
        result.append((error, message))

    producer.produce(topic, value=value, key=key, headers=headers, on_delivery=delivered)
    while not result:
        producer.poll(0.25)
    error, message = result[0]
    if error is not None:
        logging.warning("DELIVERY_FAILED topic=%s error=%s", topic, error)
        return None
    return message
