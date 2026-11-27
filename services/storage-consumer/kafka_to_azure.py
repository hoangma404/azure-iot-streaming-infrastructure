import json
import os
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer
from azure.storage.blob import ContentSettings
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
})
consumer.subscribe([TOPIC])
print(
    f"[M3] Consuming {TOPIC}; writing JSONL blobs to Azure container {CONTAINER}; "
    f"batch_size={BATCH_SIZE}, flush_interval={FLUSH_INTERVAL}s",
    flush=True,
)

buffer = []
last_flush = time.time()
sequence = 0


def flush():
    global buffer, last_flush, sequence
    if not buffer:
        return

    sequence += 1
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d/%H%M%S")
    key = f"raw/{stamp}_{sequence:06d}.jsonl"
    body = "\n".join(json.dumps(item) for item in buffer) + "\n"
    blob = container.get_blob_client(key)
    blob.upload_blob(
        body.encode("utf-8"),
        overwrite=True,
        content_settings=ContentSettings(content_type="application/x-ndjson"),
    )
    consumer.commit(asynchronous=False)
    print(
        f"[M3] Stored {len(buffer)} records -> azure://{CONTAINER}/{key}; "
        "Kafka offsets committed",
        flush=True,
    )
    buffer = []
    last_flush = time.time()


try:
    while True:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                print("[M3] Kafka error:", msg.error(), flush=True)
            else:
                try:
                    buffer.append(json.loads(msg.value().decode("utf-8")))
                except Exception as exc:
                    print("[M3] Invalid message:", exc, flush=True)

        if len(buffer) >= BATCH_SIZE or (buffer and time.time() - last_flush >= FLUSH_INTERVAL):
            flush()

except KeyboardInterrupt:
    flush()
finally:
    consumer.close()
