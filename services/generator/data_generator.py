import argparse
import ctypes
import multiprocessing as mp
import os
import random
import signal
import socket
import ssl
import time
from datetime import datetime, timezone

import orjson
import paho.mqtt.client as mqtt
from confluent_kafka import Producer


def parse_args():
    parser = argparse.ArgumentParser(
        description="High-throughput IoT Load Generator (Mode A: MQTT, Mode B: Kafka Direct)"
    )
    parser.add_argument(
        "--mode",
        choices=["mqtt", "kafka"],
        default=os.getenv("GENERATOR_MODE", "mqtt").strip().lower(),
        help="Target ingestion mode: 'mqtt' (Mode A) or 'kafka' (Mode B).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=float(os.getenv("TARGET_RATE", "0")),
        help="Total target rate in msg/s across all workers. 0 = fallback to SENSOR_COUNT / SEND_INTERVAL.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=int(os.getenv("WORKERS", "0")),
        help="Number of worker processes. 0 = auto (1 for low rate, min(4, cpu_count) for high rate).",
    )
    parser.add_argument(
        "--sensors",
        type=int,
        default=max(1, int(os.getenv("SENSOR_COUNT", "1000"))),
        help="Number of simulated sensors.",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=float(os.getenv("DURATION_SECONDS", "0")),
        help="Run duration in seconds (0 = run indefinitely).",
    )
    parser.add_argument(
        "--anomaly-rate",
        type=float,
        default=float(os.getenv("ANOMALY_RATE", "0.04")),
        help="Fraction of anomaly readings (default: 0.04 = 4%%).",
    )
    parser.add_argument(
        "--corrupt-rate",
        type=float,
        default=float(os.getenv("CORRUPT_RATE", "0.005")),
        help="Fraction of corrupt/quarantine readings (default: 0.005 = 0.5%%).",
    )
    parser.add_argument(
        "--stats-interval",
        type=float,
        default=max(1.0, float(os.getenv("STATS_INTERVAL_SEC", "5"))),
        help="Stats print interval in seconds.",
    )
    return parser.parse_args()


def build_payload(device_id: str, ts_iso: str, rng: random.Random, anomaly_rate: float, corrupt_rate: float):
    """Return (payload_bytes, is_anomaly, is_corrupt)."""
    r = rng.random()

    # ~0.5% corrupt records to exercise Spark Silver Quarantine
    if r < corrupt_rate:
        kind = rng.randint(0, 3)
        if kind == 0:
            # Malformed JSON
            return b'{"device_id": "sensor_corrupt", "temperature": ', False, True
        if kind == 1:
            # Empty device_id
            return (
                orjson.dumps(
                    {
                        "device_id": "",
                        "timestamp": ts_iso,
                        "temperature": 25.0,
                        "humidity": 50.0,
                        "vibration": 0.2,
                    }
                ),
                False,
                True,
            )
        if kind == 2:
            # Out-of-range humidity (> 100)
            return (
                orjson.dumps(
                    {
                        "device_id": device_id,
                        "timestamp": ts_iso,
                        "temperature": 28.5,
                        "humidity": 145.0,
                        "vibration": 0.25,
                    }
                ),
                False,
                True,
            )
        # Negative vibration (< 0)
        return (
            orjson.dumps(
                {
                    "device_id": device_id,
                    "timestamp": ts_iso,
                    "temperature": 27.1,
                    "humidity": 60.0,
                    "vibration": -0.75,
                }
            ),
            False,
            True,
        )

    # ~4% anomaly readings (temperature >= 40 or vibration >= 1.0)
    is_anomaly = r < (corrupt_rate + anomaly_rate)
    if is_anomaly:
        temperature = round(rng.uniform(42.0, 55.0), 2)
        vibration = round(rng.uniform(1.2, 2.0), 3)
    else:
        temperature = round(rng.uniform(20.0, 34.0), 2)
        vibration = round(rng.uniform(0.01, 0.8), 3)

    humidity = round(rng.uniform(35.0, 85.0), 2)

    return (
        orjson.dumps(
            {
                "device_id": device_id,
                "timestamp": ts_iso,
                "temperature": temperature,
                "humidity": humidity,
                "vibration": vibration,
            }
        ),
        is_anomaly,
        False,
    )


def _create_mqtt_client(worker_id: int):
    host = os.getenv("MQTT_HOST", "localhost")
    port = int(os.getenv("MQTT_PORT", "1883"))
    username = os.getenv("MQTT_USERNAME", "").strip()
    password = os.getenv("MQTT_PASSWORD", "").strip()
    use_tls = os.getenv("MQTT_USE_TLS", "false").lower() == "true"
    ca_cert = os.getenv("MQTT_CA_CERT", "").strip()

    client_id = f"iot-gen-{socket.gethostname()}-{os.getpid()}-w{worker_id}"
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=mqtt.MQTTv5,
    )

    if username and password:
        client.username_pw_set(username, password)
    elif username or password:
        raise RuntimeError("MQTT_USERNAME and MQTT_PASSWORD must both be configured")

    if use_tls:
        if not ca_cert:
            raise RuntimeError("MQTT_CA_CERT must be configured when TLS is enabled")
        client.tls_set(
            ca_certs=ca_cert,
            cert_reqs=ssl.CERT_REQUIRED,
            tls_version=ssl.PROTOCOL_TLS_CLIENT,
        )

    client.max_inflight_messages_set(65535)
    client.max_queued_messages_set(0)

    while True:
        try:
            client.connect(host, port, keepalive=60)
            break
        except OSError as exc:
            print(f"[GEN][w{worker_id}] Waiting for MQTT ({host}:{port}): {exc}", flush=True)
            time.sleep(2)

    client.loop_start()
    return client


def _create_kafka_producer():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": int(os.getenv("KAFKA_LINGER_MS", "20")),
            "batch.size": int(os.getenv("KAFKA_BATCH_SIZE", "131072")),
            "compression.type": os.getenv("KAFKA_COMPRESSION_TYPE", "lz4"),
            "acks": os.getenv("KAFKA_ACKS", "1"),
            "queue.buffering.max.messages": int(os.getenv("KAFKA_QUEUE_MAX_MESSAGES", "500000")),
            "queue.buffering.max.kbytes": int(os.getenv("KAFKA_QUEUE_MAX_KBYTES", "524288")),
        }
    )


def worker_loop(
    worker_id: int,
    mode: str,
    worker_rate: float,
    devices: list[str],
    anomaly_rate: float,
    corrupt_rate: float,
    end_time: float,
    stop_flag,
    sent_counter,
    anomaly_counter,
    corrupt_counter,
    error_counter,
):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    rng = random.Random(os.getpid() ^ int(time.time_ns() & 0xFFFFFFFF))
    num_devices = len(devices)
    idx = worker_id % num_devices

    mqtt_topic = os.getenv("MQTT_TOPIC", "iot/sensors/data")
    mqtt_qos = int(os.getenv("MQTT_QOS", "0"))
    kafka_topic = os.getenv("KAFKA_TOPIC", "iot-sensor-data")

    mqtt_client = _create_mqtt_client(worker_id) if mode == "mqtt" else None
    kafka_producer = _create_kafka_producer() if mode == "kafka" else None

    # Pace in 50ms ticks for smooth throughput and minimal syscall overhead
    tick_sec = 0.05
    local_sent = 0
    local_anom = 0
    local_corrupt = 0
    local_err = 0
    carry = 0.0
    next_flush_stats = time.monotonic() + 0.5

    try:
        while not stop_flag.value:
            tick_start = time.monotonic()
            if end_time > 0 and tick_start >= end_time:
                break

            target_this_tick = worker_rate * tick_sec + carry
            batch_count = int(target_this_tick)
            carry = target_this_tick - batch_count

            if batch_count <= 0:
                time.sleep(min(tick_sec, 0.05))
                continue

            ts_iso = datetime.now(timezone.utc).isoformat()

            if mode == "mqtt":
                for _ in range(batch_count):
                    device = devices[idx]
                    idx = (idx + 1) % num_devices
                    payload, is_anom, is_corrupt = build_payload(
                        device, ts_iso, rng, anomaly_rate, corrupt_rate
                    )
                    info = mqtt_client.publish(mqtt_topic, payload=payload, qos=mqtt_qos)
                    if info.rc == mqtt.MQTT_ERR_SUCCESS:
                        local_sent += 1
                        if is_anom:
                            local_anom += 1
                        elif is_corrupt:
                            local_corrupt += 1
                    else:
                        local_err += 1
            else:
                for i in range(batch_count):
                    device = devices[idx]
                    idx = (idx + 1) % num_devices
                    payload, is_anom, is_corrupt = build_payload(
                        device, ts_iso, rng, anomaly_rate, corrupt_rate
                    )
                    try:
                        kafka_producer.produce(kafka_topic, value=payload)
                        local_sent += 1
                        if is_anom:
                            local_anom += 1
                        elif is_corrupt:
                            local_corrupt += 1
                    except BufferError:
                        kafka_producer.poll(0.05)
                        try:
                            kafka_producer.produce(kafka_topic, value=payload)
                            local_sent += 1
                            if is_anom:
                                local_anom += 1
                            elif is_corrupt:
                                local_corrupt += 1
                        except Exception:
                            local_err += 1
                    except Exception:
                        local_err += 1

                    if (i & 255) == 255:
                        kafka_producer.poll(0)
                kafka_producer.poll(0)

            now = time.monotonic()
            if now >= next_flush_stats:
                with sent_counter.get_lock():
                    sent_counter.value += local_sent
                with anomaly_counter.get_lock():
                    anomaly_counter.value += local_anom
                with corrupt_counter.get_lock():
                    corrupt_counter.value += local_corrupt
                with error_counter.get_lock():
                    error_counter.value += local_err
                local_sent = local_anom = local_corrupt = local_err = 0
                next_flush_stats = now + 0.5

            elapsed = now - tick_start
            sleep_for = tick_sec - elapsed
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        if local_sent or local_anom or local_corrupt or local_err:
            with sent_counter.get_lock():
                sent_counter.value += local_sent
            with anomaly_counter.get_lock():
                anomaly_counter.value += local_anom
            with corrupt_counter.get_lock():
                corrupt_counter.value += local_corrupt
            with error_counter.get_lock():
                error_counter.value += local_err

        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        if kafka_producer is not None:
            kafka_producer.flush(timeout=10)


def main():
    args = parse_args()

    if args.rate > 0:
        target_rate = args.rate
    else:
        send_interval = max(0.001, float(os.getenv("SEND_INTERVAL", "2")))
        target_rate = args.sensors / send_interval

    if args.workers > 0:
        workers = args.workers
    else:
        cpu = os.cpu_count() or 2
        workers = 1 if target_rate <= 500 else min(4, cpu)

    width = max(3, len(str(args.sensors)))
    devices = [f"sensor_{i:0{width}d}" for i in range(1, args.sensors + 1)]

    stop_flag = mp.Value(ctypes.c_bool, False)
    sent_counter = mp.Value(ctypes.c_longlong, 0)
    anomaly_counter = mp.Value(ctypes.c_longlong, 0)
    corrupt_counter = mp.Value(ctypes.c_longlong, 0)
    error_counter = mp.Value(ctypes.c_longlong, 0)

    def handle_signal(signum, _frame):
        print(f"[GEN] Received signal {signum}, stopping workers...", flush=True)
        stop_flag.value = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    end_time = (time.monotonic() + args.duration) if args.duration > 0 else 0.0
    worker_rate = target_rate / workers

    print(
        f"[GEN] Starting mode={args.mode} | target_rate={target_rate:,.1f} msg/s | "
        f"workers={workers} | sensors={args.sensors} | "
        f"anomaly={args.anomaly_rate * 100:.1f}% | corrupt={args.corrupt_rate * 100:.2f}% | "
        f"duration={'infinite' if args.duration <= 0 else f'{args.duration:.0f}s'}",
        flush=True,
    )

    procs = []
    for w in range(workers):
        p = mp.Process(
            target=worker_loop,
            args=(
                w,
                args.mode,
                worker_rate,
                devices,
                args.anomaly_rate,
                args.corrupt_rate,
                end_time,
                stop_flag,
                sent_counter,
                anomaly_counter,
                corrupt_counter,
                error_counter,
            ),
        )
        p.start()
        procs.append(p)

    prev_sent = 0
    start_time = time.monotonic()
    prev_time = start_time

    try:
        while any(p.is_alive() for p in procs):
            time.sleep(min(args.stats_interval, 1.0))
            now = time.monotonic()
            if end_time > 0 and now >= end_time:
                stop_flag.value = True
            if now - prev_time >= args.stats_interval or stop_flag.value:
                curr_sent = sent_counter.value
                curr_anom = anomaly_counter.value
                curr_corrupt = corrupt_counter.value
                curr_err = error_counter.value
                rate = (curr_sent - prev_sent) / max(0.001, now - prev_time)
                print(
                    f"[GEN][mode={args.mode}] rate={rate:,.1f} msg/s | total={curr_sent:,} | "
                    f"anomalies={curr_anom:,} | corrupt={curr_corrupt:,} | errors={curr_err:,}",
                    flush=True,
                )
                prev_sent = curr_sent
                prev_time = now
                if stop_flag.value:
                    break
    finally:
        stop_flag.value = True
        for p in procs:
            p.join(timeout=15)
            if p.is_alive():
                p.terminate()

        total_elapsed = max(0.001, time.monotonic() - start_time)
        total_sent = sent_counter.value
        print(
            f"[GEN] Finished mode={args.mode} in {total_elapsed:.1f}s | "
            f"avg_rate={total_sent / total_elapsed:,.1f} msg/s | total={total_sent:,} | "
            f"anomalies={anomaly_counter.value:,} | corrupt={corrupt_counter.value:,} | "
            f"errors={error_counter.value:,}",
            flush=True,
        )


if __name__ == "__main__":
    main()
