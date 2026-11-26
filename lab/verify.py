import json
import os
import sys
import time
from bisect import bisect_right, insort
from collections import defaultdict
from contextlib import closing
from datetime import datetime
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from .common import BOOTSTRAP, DLT, EVENTS, PARTITIONS, database


def dlt_snapshot():
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"verify-{uuid4()}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "allow.auto.create.topics": False,
    })
    try:
        assignments = []
        end_offsets = {}
        for partition in range(PARTITIONS):
            tp = TopicPartition(DLT, partition)
            low, high = client.get_watermark_offsets(tp, timeout=5)
            if low < high:
                assignments.append(TopicPartition(DLT, partition, low))
                end_offsets[partition] = high
        records = []
        if assignments:
            client.assign(assignments)
        deadline = time.monotonic() + 30
        while end_offsets:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"DLT snapshot incomplete for partitions {end_offsets}")
            message = client.poll(0.5)
            if message is None:
                continue
            if message.error() is not None:
                if message.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(message.error())
                continue
            part = message.partition()
            end = end_offsets.get(part)
            if end is None:
                continue
            if message.offset() < end:
                records.append((json.loads(message.value()), dict(message.headers() or ())))
            if message.offset() >= end - 1:
                del end_offsets[part]
        return records
    finally:
        client.close()


def order_violations(rows):
    seen = defaultdict(list)
    late_events = inversions = 0
    for row in rows:
        previous = seen[row["user_id"]]
        greater = len(previous) - bisect_right(previous, row["seq"])
        inversions += greater
        late_events += greater > 0
        insort(previous, row["seq"])
    return late_events, inversions


def has_valid_headers(headers):
    try:
        return (
            bool(headers["error"])
            and headers["source_topic"] == EVENTS.encode()
            and 0 <= int(headers["source_partition"]) < PARTITIONS
            and int(headers["source_offset"]) >= 0
        )
    except (KeyError, TypeError, ValueError):
        return False


def verify():
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    print(f"{os.getenv('GITHUB_LOGIN', '7box7')} {now}", flush=True)
    try:
        with closing(database()) as db:
            db.execute("BEGIN")
            generated = list(db.execute("SELECT * FROM generated ORDER BY user_id, seq"))
            sink = list(db.execute("SELECT * FROM sink ORDER BY id"))
            dedup = db.execute("SELECT count FROM dedup WHERE id = 1").fetchone()[0]
        dlt = dlt_snapshot()
    except Exception as exc:
        print(f"VERIFY_ERROR {exc}", file=sys.stderr)
        return 2

    sink_by_id = {row["event_id"]: row for row in sink}
    dlt_by_id = {}
    bad_headers = 0
    for event, headers in dlt:
        dlt_by_id[event["event_id"]] = event
        bad_headers += not has_valid_headers(headers)

    missing = []
    wrong = 0
    gaps = 0
    last_seq = defaultdict(int)
    for row in generated:
        user_id, seq, event_id = row["user_id"], row["seq"], row["event_id"]
        gaps += max(0, seq - last_seq[user_id] - 1)
        last_seq[user_id] = seq
        correct, other = (dlt_by_id, sink_by_id) if row["poison"] else (sink_by_id, dlt_by_id)
        seen = correct.get(event_id)
        if seen is None:
            missing.append((user_id, seq, event_id, row["acked"]))
        if event_id in other or (seen is not None and (seen["user_id"], seen["seq"]) != (user_id, seq)):
            wrong += 1

    known = {row["event_id"] for row in generated}
    unexpected = (sink_by_id.keys() | dlt_by_id.keys()) - known
    late_events, inversions = order_violations(sink)
    acked = sum(row["acked"] for row in generated)
    print(f"generated={len(generated)} acknowledged={acked} users={len(last_seq)}")
    print(f"sink={len(sink)} poison_expected={sum(row['poison'] for row in generated)} "
          f"dlt_unique={len(dlt_by_id)} dlt_replays={len(dlt) - len(dlt_by_id)}")
    print(f"seq_gaps_in_generated={gaps} missing={len(missing)} "
          f"missing_acknowledged={sum(item[3] for item in missing)}")
    print(f"dedup_discarded={dedup} late_events={late_events} order_inversions={inversions}")
    print(f"wrong_destination_or_data={wrong} invalid_dlt_headers={bad_headers} "
          f"unexpected_events={len(unexpected)}")
    for user_id, seq, event_id, ack in missing[:5]:
        print(f"MISSING {user_id} seq={seq} event_id={event_id} acknowledged={ack}")

    # Inversions are an observation, not a data loss error in KEY_MODE=none.
    if gaps or missing or wrong or bad_headers or unexpected or acked != len(generated) or not generated:
        print("VERIFY INCOMPLETE")
        return 1
    print("VERIFY OK")
    return 0
