import json
import logging
import math
import os
import threading
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from azure.iot.device import IoTHubDeviceClient, Message


# ---------- Configuration ----------

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "iot/sensors/data")
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

IOT_HUB_CONNECTION_STRING = os.getenv(
    "AZURE_IOT_DEVICE_CONNECTION_STRING"
)

SEND_INTERVAL_SECONDS = int(os.getenv("SEND_INTERVAL_SECONDS", "60"))
MAX_MESSAGES_PER_DAY = int(os.getenv("MAX_MESSAGES_PER_DAY", "6000"))
STATE_FILE = os.getenv("STATE_FILE", "/data/bridge-state.json")

TEMP_ALERT_THRESHOLD = 40.0
VIBRATION_ALERT_THRESHOLD = 1.0


# ---------- Logging ----------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [IOT-HUB-BRIDGE] %(levelname)s: %(message)s",
)


# ---------- Validation ----------

if not IOT_HUB_CONNECTION_STRING:
    raise RuntimeError("AZURE_IOT_DEVICE_CONNECTION_STRING is required")

if not MQTT_USERNAME or not MQTT_PASSWORD:
    raise RuntimeError("MQTT_USERNAME and MQTT_PASSWORD are required")

if SEND_INTERVAL_SECONDS < 60:
    raise RuntimeError("SEND_INTERVAL_SECONDS must be at least 60")

if MAX_MESSAGES_PER_DAY < 1:
    raise RuntimeError("MAX_MESSAGES_PER_DAY must be positive")


# ---------- Persistent quota state ----------

def utc_date():
    return datetime.now(timezone.utc).date().isoformat()


def load_quota_state():
    if not os.path.exists(STATE_FILE):
        return {
            "date": utc_date(),
            "messages_sent": 0,
            "last_sent_epoch": 0
        }

    with open(STATE_FILE, "r", encoding="utf-8") as file:
        state = json.load(file)

    required = {"date", "messages_sent", "last_sent_epoch"}
    if not required.issubset(state):
        raise RuntimeError("Invalid quota state file; refusing to start")

    return state


def save_quota_state(state):
    directory = os.path.dirname(STATE_FILE)
    os.makedirs(directory, exist_ok=True)

    temporary_file = STATE_FILE + ".tmp"

    with open(temporary_file, "w", encoding="utf-8") as file:
        json.dump(state, file)

    os.replace(temporary_file, STATE_FILE)


quota_state = load_quota_state()


def reserve_message_slot():
    global quota_state

    today = utc_date()

    if quota_state["date"] != today:
        quota_state = {
            "date": today,
            "messages_sent": 0,
            "last_sent_epoch": quota_state["last_sent_epoch"]
        }

    now = time.time()

    if quota_state["messages_sent"] >= MAX_MESSAGES_PER_DAY:
        logging.warning("Daily message budget reached; skipping this window")
        return False

    elapsed = now - quota_state["last_sent_epoch"]

    if elapsed < SEND_INTERVAL_SECONDS:
        logging.warning("Minimum send interval not reached; skipping window")
        return False

    # Reserve before sending. A failed send still consumes this local slot
    # to avoid uncontrolled retries and accidental quota exhaustion.
    quota_state["messages_sent"] += 1
    quota_state["last_sent_epoch"] = now
    save_quota_state(quota_state)

    return True


# ---------- Aggregation ----------

def new_window():
    return {
        "reading_count": 0,
        "devices": set(),
        "temperature_sum": 0.0,
        "temperature_max": None,
        "humidity_sum": 0.0,
        "vibration_sum": 0.0,
        "vibration_max": None,
        "temperature_alert_count": 0,
        "vibration_alert_count": 0,
        "started_at": datetime.now(timezone.utc).isoformat()
    }


window = new_window()
window_lock = threading.Lock()


def on_message(client, userdata, msg):
    global window

    try:
        payload = json.loads(msg.payload.decode("utf-8"))

        device_id = payload["device_id"]
        temperature = float(payload["temperature"])
        humidity = float(payload["humidity"])
        vibration = float(payload["vibration"])

        if not isinstance(device_id, str) or not device_id:
            raise ValueError("Invalid device_id")

        values = [temperature, humidity, vibration]
        if not all(math.isfinite(value) for value in values):
            raise ValueError("Non-finite sensor value")

        if not all(0 <= value <= 1000 for value in values):
            raise ValueError("Sensor value outside accepted range")

        with window_lock:
            window["reading_count"] += 1
            window["devices"].add(device_id)

            window["temperature_sum"] += temperature
            window["humidity_sum"] += humidity
            window["vibration_sum"] += vibration

            current_max = window["temperature_max"]
            window["temperature_max"] = (
                temperature if current_max is None
                else max(current_max, temperature)
            )

            current_max = window["vibration_max"]
            window["vibration_max"] = (
                vibration if current_max is None
                else max(current_max, vibration)
            )

            if temperature >= TEMP_ALERT_THRESHOLD:
                window["temperature_alert_count"] += 1

            if vibration >= VIBRATION_ALERT_THRESHOLD:
                window["vibration_alert_count"] += 1

    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        logging.warning("Ignoring invalid MQTT message: %s", exc)


def take_window_snapshot():
    global window

    with window_lock:
        snapshot = window
        window = new_window()

    return snapshot


def build_aggregate(data):
    count = data["reading_count"]

    if count == 0:
        return None

    return {
        "messageType": "sensor-aggregate",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "windowStartedAt": data["started_at"],
        "windowSeconds": SEND_INTERVAL_SECONDS,
        "sensorCount": len(data["devices"]),
        "readingCount": count,
        "averageTemperature": round(data["temperature_sum"] / count, 2),
        "maxTemperature": data["temperature_max"],
        "averageHumidity": round(data["humidity_sum"] / count, 2),
        "averageVibration": round(data["vibration_sum"] / count, 3),
        "maxVibration": data["vibration_max"],
        "temperatureAlertCount": data["temperature_alert_count"],
        "vibrationAlertCount": data["vibration_alert_count"]
    }


# ---------- Azure IoT Hub ----------

def connect_iot_hub():
    client = IoTHubDeviceClient.create_from_connection_string(
        IOT_HUB_CONNECTION_STRING
    )
    client.connect()
    logging.info("Connected to Azure IoT Hub")
    return client


def send_aggregate(client, aggregate):
    message = Message(json.dumps(aggregate))
    message.content_type = "application/json"
    message.content_encoding = "utf-8"

    client.send_message(message)

    logging.info(
        "Telemetry sent: sensors=%d readings=%d",
        aggregate["sensorCount"],
        aggregate["readingCount"]
    )


# ---------- MQTT ----------

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logging.info("Connected to MQTT broker %s:%d", MQTT_HOST, MQTT_PORT)
        client.subscribe(MQTT_TOPIC, qos=1)
        logging.info("Subscribed to %s", MQTT_TOPIC)
    else:
        logging.error("MQTT connection failed: %s", rc)


def main():
    iot_client = None

    mqtt_client = mqtt.Client(
        client_id="iot-hub-bridge"
    )

    mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.reconnect_delay_set(min_delay=1, max_delay=30)

    logging.info("Connecting to Azure IoT Hub...")
    while iot_client is None:
        try:
            iot_client = connect_iot_hub()
        except Exception as exc:
            logging.error("IoT Hub connection failed: %s", exc)
            time.sleep(10)

    logging.info("Connecting to MQTT broker...")
    mqtt_client.connect(MQTT_HOST, MQTT_PORT, 60)
    mqtt_client.loop_start()

    logging.info(
        "Bridge started: topic=%s interval=%ds daily_limit=%d",
        MQTT_TOPIC,
        SEND_INTERVAL_SECONDS,
        MAX_MESSAGES_PER_DAY
    )

    next_flush = time.monotonic() + SEND_INTERVAL_SECONDS

    try:
        while True:
            time.sleep(1)

            if time.monotonic() < next_flush:
                continue

            next_flush = time.monotonic() + SEND_INTERVAL_SECONDS

            snapshot = take_window_snapshot()
            aggregate = build_aggregate(snapshot)

            if aggregate is None:
                logging.info("No readings in this window; skipping")
                continue

            if not reserve_message_slot():
                continue

            try:
                send_aggregate(iot_client, aggregate)
            except Exception as exc:
                logging.error("IoT Hub send failed: %s", exc)

                try:
                    iot_client.disconnect()
                except Exception:
                    pass

                iot_client = None

                while iot_client is None:
                    try:
                        iot_client = connect_iot_hub()
                    except Exception as reconnect_error:
                        logging.error(
                            "IoT Hub reconnect failed: %s",
                            reconnect_error
                        )
                        time.sleep(10)

    except KeyboardInterrupt:
        logging.info("Stopping bridge...")

    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()

        if iot_client is not None:
            iot_client.disconnect()


if __name__ == "__main__":
    main()
