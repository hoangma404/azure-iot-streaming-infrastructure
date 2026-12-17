import os
import signal
import socket
import threading
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "iot/sensors/data")
MQTT_SHARE_GROUP = os.getenv("MQTT_SHARE_GROUP", "iot-bridge").strip()
MQTT_QOS = int(os.getenv("MQTT_QOS", "0"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "").strip()
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "").strip()
MQTT_CLIENT_ID = os.getenv(
    "MQTT_CLIENT_ID",
    f"mqtt-kafka-bridge-{socket.gethostname()}-{os.getpid()}",
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensor-data")
KAFKA_LINGER_MS = int(os.getenv("KAFKA_LINGER_MS", "20"))
KAFKA_BATCH_SIZE = int(os.getenv("KAFKA_BATCH_SIZE", "131072"))
KAFKA_COMPRESSION_TYPE = os.getenv("KAFKA_COMPRESSION_TYPE", "lz4")
KAFKA_ACKS = os.getenv("KAFKA_ACKS", "1")
KAFKA_QUEUE_MAX_MESSAGES = int(os.getenv("KAFKA_QUEUE_MAX_MESSAGES", "500000"))
KAFKA_QUEUE_MAX_KBYTES = int(os.getenv("KAFKA_QUEUE_MAX_KBYTES", "524288"))

STATS_INTERVAL_SEC = max(1, int(os.getenv("STATS_INTERVAL_SEC", "5")))


def resolve_subscribe_topic(topic: str, share_group: str) -> str:
    if topic.startswith("$share/") or not share_group:
        return topic
    return f"$share/{share_group}/{topic}"


SUBSCRIBE_TOPIC = resolve_subscribe_topic(MQTT_TOPIC, MQTT_SHARE_GROUP)

producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "linger.ms": KAFKA_LINGER_MS,
        "batch.size": KAFKA_BATCH_SIZE,
        "compression.type": KAFKA_COMPRESSION_TYPE,
        "acks": KAFKA_ACKS,
        "queue.buffering.max.messages": KAFKA_QUEUE_MAX_MESSAGES,
        "queue.buffering.max.kbytes": KAFKA_QUEUE_MAX_KBYTES,
    }
)

stats_lock = threading.Lock()
rx_total = 0
delivered_total = 0
error_total = 0
stop_event = threading.Event()


def on_delivery(err, _msg):
    global delivered_total, error_total
    if err is not None:
        with stats_lock:
            error_total += 1
    else:
        with stats_lock:
            delivered_total += 1


def on_connect(client, _userdata, _flags, reason_code, _properties):
    print(
        f"[BRIDGE] MQTT v5 connected (client_id={MQTT_CLIENT_ID}, reason={reason_code}); "
        f"subscribing to {SUBSCRIBE_TOPIC} (qos={MQTT_QOS})",
        flush=True,
    )
    client.subscribe(SUBSCRIBE_TOPIC, qos=MQTT_QOS)


def on_disconnect(_client, _userdata, _disconnect_flags, reason_code, _properties):
    if not stop_event.is_set():
        print(f"[BRIDGE] MQTT disconnected: reason={reason_code}", flush=True)


def on_message(_client, _userdata, msg):
    global rx_total, error_total
    payload = msg.payload
    try:
        producer.produce(KAFKA_TOPIC, value=payload, on_delivery=on_delivery)
        producer.poll(0)
        with stats_lock:
            rx_total += 1
    except BufferError:
        producer.poll(0.05)
        try:
            producer.produce(KAFKA_TOPIC, value=payload, on_delivery=on_delivery)
            producer.poll(0)
            with stats_lock:
                rx_total += 1
        except Exception:
            with stats_lock:
                error_total += 1
    except Exception:
        with stats_lock:
            error_total += 1


def stats_reporter():
    prev_rx = 0
    prev_time = time.monotonic()
    while not stop_event.wait(STATS_INTERVAL_SEC):
        producer.poll(0)
        now = time.monotonic()
        elapsed = max(0.001, now - prev_time)
        with stats_lock:
            curr_rx = rx_total
            curr_del = delivered_total
            curr_err = error_total
        rate = (curr_rx - prev_rx) / elapsed
        print(
            f"[BRIDGE] rate={rate:,.1f} msg/s | rx_total={curr_rx:,} | "
            f"delivered={curr_del:,} | errors={curr_err:,} | queue={len(producer):,}",
            flush=True,
        )
        prev_rx = curr_rx
        prev_time = now


def main():
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID,
        protocol=mqtt.MQTTv5,
    )

    if MQTT_USERNAME and MQTT_PASSWORD:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    elif MQTT_USERNAME or MQTT_PASSWORD:
        raise RuntimeError("MQTT_USERNAME and MQTT_PASSWORD must both be configured")

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=10)

    def handle_signal(signum, _frame):
        print(f"[BRIDGE] Received signal {signum}, shutting down...", flush=True)
        stop_event.set()
        client.disconnect()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    while not stop_event.is_set():
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            break
        except OSError as exc:
            print(f"[BRIDGE] Waiting for MQTT ({MQTT_HOST}:{MQTT_PORT}): {exc}", flush=True)
            time.sleep(3)

    if stop_event.is_set():
        return

    reporter = threading.Thread(target=stats_reporter, daemon=True)
    reporter.start()

    print(
        f"[BRIDGE] Bridging {SUBSCRIBE_TOPIC} -> Kafka {KAFKA_TOPIC} ({KAFKA_BOOTSTRAP}) | "
        f"linger.ms={KAFKA_LINGER_MS}, batch.size={KAFKA_BATCH_SIZE}, "
        f"compression={KAFKA_COMPRESSION_TYPE}, acks={KAFKA_ACKS}",
        flush=True,
    )

    try:
        client.loop_forever()
    finally:
        stop_event.set()
        remaining = producer.flush(timeout=10)
        print(
            f"[BRIDGE] Stopped. rx_total={rx_total:,} delivered={delivered_total:,} "
            f"errors={error_total:,} unflushed={remaining}",
            flush=True,
        )


if __name__ == "__main__":
    main()
