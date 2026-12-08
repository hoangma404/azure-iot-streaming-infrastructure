import hashlib
import json
import os
import signal
import time
import uuid
from datetime import datetime, timezone

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import ContentSettings
from confluent_kafka import Consumer, TopicPartition
from common import blob_service_client, ensure_container

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensor-data")
GROUP = os.getenv("KAFKA_GROUP", "azure-storage-group")
CONTAINER = os.getenv("RAW_CONTAINER", "iot-raw")
BATCH_SIZE = int(os.getenv("RAW_BATCH_SIZE", "250"))
FLUSH_INTERVAL = float(os.getenv("RAW_FLUSH_INTERVAL", "5"))

service = None
container = None
while True:
    try:
        service = blob_service_client()
        container = ensure_container(service, CONTAINER)
        break
    except Exception as exc:
        print("[M3] Waiting for Azure Blob Storage configuration/service:", repr(exc), flush=True)
        time.sleep(5)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
})
consumer.subscribe([TOPIC])
print(
    f"[M3] Consuming {TOPIC}; writing JSONL blobs to Azure container {CONTAINER}; "
    f"batch_size={BATCH_SIZE}, flush_interval={FLUSH_INTERVAL}s",
    flush=True,
)

RUN_ID = uuid.uuid4().hex[:8]
running = True


def _handle_signal(signum, frame):
    global running
    running = False


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)

buffer = []
batch_offsets = {}
pending_batch = None
paused_partitions = set()
last_flush = time.time()
sequence = 0


def _remaining_budget(deadline):
    if deadline is None:
        return None
    return deadline - time.monotonic()


def _sleep_with_budget(seconds, deadline):
    remaining = _remaining_budget(deadline)
    if remaining is not None:
        if remaining <= 0:
            return False
        seconds = min(seconds, remaining)
    time.sleep(seconds)
    return True


def freeze_batch():
    global buffer, batch_offsets, pending_batch, sequence
    if pending_batch is not None or (not buffer and not batch_offsets):
        return

    offsets = [
        TopicPartition(topic, partition, offset + 1)
        for (topic, partition), offset in batch_offsets.items()
    ]

    if buffer:
        sequence += 1
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d/%H%M%S")
        blob_key = f"raw/{stamp}_{RUN_ID}_{sequence:06d}.jsonl"
        payload = ("\n".join(json.dumps(item) for item in buffer) + "\n").encode("utf-8")
        pending_batch = {
            "blob_key": blob_key,
            "payload": payload,
            "sha256": hashlib.sha256(payload).digest(),
            "record_count": len(buffer),
            "offsets": offsets,
            "uploaded": False,
        }
    else:
        pending_batch = {
            "blob_key": None,
            "payload": None,
            "sha256": None,
            "record_count": 0,
            "offsets": offsets,
            "uploaded": True,
        }

    buffer = []
    batch_offsets = {}


def verify_existing_blob(blob_client, expected_sha256, deadline=None):
    remaining = _remaining_budget(deadline)
    if remaining is not None and remaining < 1.0:
        return False
    op_timeout = 5.0 if remaining is None else min(5.0, remaining)
    try:
        downloaded = blob_client.download_blob(
            timeout=int(op_timeout),
            connection_timeout=op_timeout,
            read_timeout=op_timeout,
        ).readall()
        return hashlib.sha256(downloaded).digest() == expected_sha256
    except Exception as exc:
        print(f"[M3] Blob verification failed: {exc}", flush=True)
        return False


def upload_pending(max_attempts=3, base_delay=1.0, deadline=None):
    blob = container.get_blob_client(pending_batch["blob_key"])
    for attempt in range(1, max_attempts + 1):
        remaining = _remaining_budget(deadline)
        if remaining is not None and remaining < 1.0:
            return False
        op_timeout = 5.0 if remaining is None else min(5.0, remaining)
        try:
            blob.upload_blob(
                pending_batch["payload"],
                overwrite=False,
                timeout=int(op_timeout),
                connection_timeout=op_timeout,
                read_timeout=op_timeout,
                content_settings=ContentSettings(content_type="application/x-ndjson"),
            )
            pending_batch["uploaded"] = True
            return True
        except ResourceExistsError:
            if verify_existing_blob(blob, pending_batch["sha256"], deadline=deadline):
                pending_batch["uploaded"] = True
                return True
            return False
        except Exception as exc:
            if attempt == max_attempts:
                print(f"[M3] Upload failed after {max_attempts} attempts: {exc}", flush=True)
                return False
            if not _sleep_with_budget(base_delay * (2 ** (attempt - 1)), deadline):
                return False
    return False


def commit_pending(max_attempts=3, base_delay=1.0, deadline=None):
    expected_offsets = {
        (tp.topic, tp.partition): tp.offset for tp in pending_batch["offsets"]
    }
    for attempt in range(1, max_attempts + 1):
        remaining = _remaining_budget(deadline)
        if remaining is not None and remaining < 1.0:
            return False
        try:
            committed = consumer.commit(offsets=pending_batch["offsets"], asynchronous=False)
            if not committed:
                raise RuntimeError("Kafka commit returned no partition results")
            failed = [tp for tp in committed if tp.error is not None]
            if failed:
                for tp in failed:
                    print(
                        f"[M3] Kafka commit error on {tp.topic}[{tp.partition}]: {tp.error}",
                        flush=True,
                    )
                raise RuntimeError(f"Kafka commit failed for {len(failed)} partition(s)")
            committed_offsets = {
                (tp.topic, tp.partition): tp.offset for tp in committed
            }
            for key, expected_offset in expected_offsets.items():
                actual_offset = committed_offsets.get(key)
                if actual_offset != expected_offset:
                    print(
                        f"[M3] Kafka commit offset mismatch on {key[0]}[{key[1]}]: "
                        f"expected={expected_offset}, actual={actual_offset}",
                        flush=True,
                    )
                    raise RuntimeError(f"Kafka commit offset mismatch on {key[0]}[{key[1]}]")
            return True
        except Exception as exc:
            if attempt == max_attempts:
                print(f"[M3] Kafka commit failed after {max_attempts} attempts: {exc}", flush=True)
                return False
            if not _sleep_with_budget(base_delay * (2 ** (attempt - 1)), deadline):
                return False
    return False


def flush_pending(max_attempts=3, deadline=None):
    global pending_batch, last_flush
    if pending_batch is None:
        return True

    if not pending_batch["uploaded"]:
        if not upload_pending(max_attempts=max_attempts, deadline=deadline):
            return False

    if not commit_pending(max_attempts=max_attempts, deadline=deadline):
        return False

    if pending_batch["record_count"] > 0:
        print(
            f"[M3] Stored {pending_batch['record_count']} records -> "
            f"azure://{CONTAINER}/{pending_batch['blob_key']}; Kafka offsets committed",
            flush=True,
        )
    else:
        print("[M3] Committed offsets for discarded malformed messages", flush=True)

    pending_batch = None
    last_flush = time.time()
    return True


def _process_message(msg):
    if msg is None:
        return
    if msg.error():
        print("[M3] Kafka error:", msg.error(), flush=True)
        return
    batch_offsets[(msg.topic(), msg.partition())] = msg.offset()
    try:
        buffer.append(json.loads(msg.value().decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(
            f"[M3] Malformed message at {msg.topic()}[{msg.partition()}]@{msg.offset()} "
            f"intentionally discarded: {exc}",
            flush=True,
        )


def _sync_pause_state(should_pause):
    global paused_partitions
    assignment = consumer.assignment()
    if not assignment:
        if not should_pause:
            paused_partitions.clear()
        return

    assigned_map = {(tp.topic, tp.partition): tp for tp in assignment}
    paused_partitions.intersection_update(assigned_map.keys())

    if should_pause:
        to_pause = [tp for key, tp in assigned_map.items() if key not in paused_partitions]
        if to_pause:
            consumer.pause(to_pause)
            paused_partitions.update((tp.topic, tp.partition) for tp in to_pause)
    elif paused_partitions:
        to_resume = [tp for key, tp in assigned_map.items() if key in paused_partitions]
        if to_resume:
            consumer.resume(to_resume)
        paused_partitions.clear()


try:
    while running:
        if pending_batch is None:
            _sync_pause_state(False)
            msg = consumer.poll(1.0)
            _process_message(msg)

            if len(buffer) >= BATCH_SIZE or (
                (buffer or batch_offsets) and time.time() - last_flush >= FLUSH_INTERVAL
            ):
                freeze_batch()

        if pending_batch is not None:
            _sync_pause_state(True)
            if flush_pending(max_attempts=3):
                _sync_pause_state(False)
            else:
                backoff_end = time.monotonic() + 2.0
                while running and time.monotonic() < backoff_end:
                    _sync_pause_state(True)
                    msg = consumer.poll(0.1)
                    _process_message(msg)
finally:
    shutdown_deadline = time.monotonic() + 25.0
    if pending_batch is None and (buffer or batch_offsets):
        freeze_batch()
    if pending_batch is not None:
        if not flush_pending(max_attempts=2, deadline=shutdown_deadline):
            print("[M3] Shutdown flush incomplete; leaving uncommitted offsets for redelivery", flush=True)
    consumer.close()
