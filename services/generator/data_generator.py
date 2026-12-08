import json
import os
import random
import ssl
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

HOST = os.getenv("MQTT_HOST", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC = os.getenv("MQTT_TOPIC", "iot/sensors/data")
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
MQTT_USE_TLS = os.getenv("MQTT_USE_TLS", "false").lower() == "true"
MQTT_CA_CERT = os.getenv("MQTT_CA_CERT")
INTERVAL = float(os.getenv("SEND_INTERVAL", "2"))
SENSOR_COUNT = max(1, int(os.getenv("SENSOR_COUNT", "100")))
DEVICES = [f"sensor_{i:03d}" for i in range(1, SENSOR_COUNT + 1)]

client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="iot-data-generator",
)

if MQTT_USERNAME and MQTT_PASSWORD:
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
elif MQTT_USERNAME or MQTT_PASSWORD:
    raise RuntimeError("MQTT_USERNAME and MQTT_PASSWORD must both be configured")

if MQTT_USE_TLS:
    if not MQTT_CA_CERT:
        raise RuntimeError("MQTT_CA_CERT must be configured when TLS is enabled")

    client.tls_set(
        ca_certs=MQTT_CA_CERT,
        cert_reqs=ssl.CERT_REQUIRED,
        tls_version=ssl.PROTOCOL_TLS_CLIENT,
    )


while True:
    try:
        client.connect(HOST, PORT, 60)
        break
    except OSError as exc:
        print(f"Waiting for MQTT broker: {exc}", flush=True)
        time.sleep(3)

client.loop_start()
print(
    f"[M1] Publishing {SENSOR_COUNT} simulated sensors to {TOPIC}; "
    f"one reading per sensor every {INTERVAL}s",
    flush=True,
)

try:
    while True:
        cycle_start = time.monotonic()

        for device in DEVICES:
            temperature = round(random.uniform(20, 34), 2)
            humidity = round(random.uniform(35, 85), 2)
            vibration = round(random.uniform(0.01, 0.8), 3)

            # Inject occasional abnormal readings so the alert pipeline can be demonstrated.
            if random.random() < 0.04:
                temperature = round(random.uniform(42, 55), 2)
                vibration = round(random.uniform(1.2, 2.0), 3)

            payload = {
                "device_id": device,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "temperature": temperature,
                "humidity": humidity,
                "vibration": vibration,
            }

            info = client.publish(TOPIC, json.dumps(payload), qos=1)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                print(f"[M1] Publish failed for {device}: rc={info.rc}", flush=True)

        elapsed = time.monotonic() - cycle_start
        time.sleep(max(0, INTERVAL - elapsed))

except KeyboardInterrupt:
    pass
finally:
    client.loop_stop()
    client.disconnect()
