import ssl
import getpass
import time
import uuid
import paho.mqtt.client as mqtt
import json
from datetime import datetime, timezone

HOST = "20.187.69.158"
PORT = 31884
TOPIC = "iot/sensors/data"
CA_FILE = r"C:\Users\Duc Hoang\ca.crt"

username = input("MQTT username: ")
password = getpass.getpass("MQTT password: ")

client_id = "tls-test-" + uuid.uuid4().hex[:8]
connected = False
published = False

def on_connect(client, userdata, flags, reason_code, properties):
    global connected
    print("MQTT connection result:", reason_code)
    if reason_code == 0:
        connected = True
    else:
        print("Authentication or connection failed.")

def on_publish(client, userdata, mid, reason_code, properties):
    global published
    published = True
    print("MQTT publish acknowledged.")

client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id=client_id,
    protocol=mqtt.MQTTv311
)

client.username_pw_set(username, password)
client.tls_set(ca_certs=CA_FILE, cert_reqs=ssl.CERT_REQUIRED)
client.on_connect = on_connect
client.on_publish = on_publish

try:
    print("Connecting to Mosquitto over TLS...")
    client.connect(HOST, PORT, keepalive=30)
    client.loop_start()

    deadline = time.time() + 15
    while not connected and time.time() < deadline:
        time.sleep(0.2)

    if connected:
        from datetime import datetime, timezone

        payload = json.dumps({
            "device_id": "tls-test-001",
         "timestamp": datetime.now(timezone.utc).isoformat(),
         "temperature": 25.5,
         "humidity": 60.0,
         "vibration": 0.2
        })

        info = client.publish(TOPIC, payload, qos=1)

        if info.rc == mqtt.MQTT_ERR_SUCCESS:
            info.wait_for_publish(timeout=10)

        print("Publish acknowledged:", info.is_published())
    else:
        print("MQTT connection timeout.")

except Exception as e:
    print(type(e).__name__ + ":", e)

finally:
    client.disconnect()
    client.loop_stop()

print("Connection successful:", connected)
print("Publish successful:", published)
