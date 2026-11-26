import json
import logging
import os
import random
import time
from contextlib import closing
from datetime import datetime, timezone
from uuid import uuid4

from .common import EVENTS, database, publish, retry_sqlite_busy, sender, shutdown_flag

EVENT_TYPES = ("page_view", "add_to_cart", "purchase")
USERS_PER_WORKER = 12


def create_event(db, worker, key_mode):
    last_id = db.execute(
        "SELECT count(*) FROM generated WHERE producer = ?", (worker,)
    ).fetchone()[0]
    user_id = f"user-{worker}-{last_id % USERS_PER_WORKER:02d}"
    seq = last_id // USERS_PER_WORKER + 1
    event_id = str(uuid4())
    poison = random.random() < 0.02
    body = json.dumps({
        "event_id": event_id,
        "user_id": user_id,
        "type": random.choice(EVENT_TYPES),
        "seq": seq,
        "produced_at": datetime.now(timezone.utc).isoformat(),
        "payload": {"poison": poison, "page": f"/products/{random.randint(1, 40)}"},
    })
    retry_sqlite_busy(
        db.execute,
        """INSERT INTO generated(producer, user_id, seq, event_id, body, poison, key_mode)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (worker, user_id, seq, event_id, body, int(poison), key_mode),
    )
    return db.execute("SELECT * FROM generated WHERE event_id = ?", (event_id,)).fetchone()


def produce():
    worker = int(os.environ["WORKER_ID"])
    key_mode = os.environ["KEY_MODE"]
    rate = float(os.environ["EVENTS_PER_SECOND"])
    if key_mode not in {"none", "user_id"} or rate <= 0:
        raise ValueError("Expected KEY_MODE=user_id|none and EVENTS_PER_SECOND > 0")
    producer = sender(f"producer-{worker}")
    stopped = shutdown_flag()
    logging.info("PRODUCER_START worker=%s key_mode=%s rate=%g/s", worker, key_mode, rate)
    with closing(database()) as db:
        produced = 0
        try:
            while not stopped.is_set():
                started = time.monotonic()
                event = db.execute(
                    """SELECT * FROM generated WHERE producer = ? AND acked = 0
                       ORDER BY id LIMIT 1""", (worker,),
                ).fetchone()
                if event is None:
                    event = create_event(db, worker, key_mode)
                key = event["user_id"] if event["key_mode"] == "user_id" else None
                message = publish(producer, EVENTS, event["body"], key)
                if message is None:
                    logging.warning("PRODUCER_RETRY worker=%s event_id=%s", worker, event["event_id"])
                    stopped.wait(1)
                    continue
                retry_sqlite_busy(
                    db.execute, "UPDATE generated SET acked = 1 WHERE id = ?", (event["id"],)
                )
                produced += 1
                if produced == 1 or produced % 100 == 0:
                    logging.info(
                        "PRODUCED worker=%s count=%s %s[%s]@%s", worker, produced,
                        message.topic(), message.partition(), message.offset(),
                    )
                stopped.wait(max(0, 1 / rate - (time.monotonic() - started)))
        finally:
            queued = producer.flush(15)
            logging.info("PRODUCER_STOP worker=%s acked=%s buffer_remaining=%s", worker, produced, queued)
            if queued:
                raise RuntimeError(f"{queued} messages were still buffered at exit")
