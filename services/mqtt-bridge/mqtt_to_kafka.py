import json, os, time
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "iot/sensors/data")
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot-sensor-data")

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

def delivered(err, msg):
    if err:
        print("[M2] Kafka delivery failed:", err, flush=True)
    else:
        print(f"[M2] Kafka topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}", flush=True)

def on_connect(client, userdata, flags, reason_code, properties):
    print(f"[M2] MQTT connected: {reason_code}", flush=True)
    client.subscribe(MQTT_TOPIC, qos=1)

def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        producer.produce(KAFKA_TOPIC, json.dumps(payload).encode("utf-8"), callback=delivered)
        producer.poll(0)
    except Exception as exc:
        print("[M2] Message error:", exc, flush=True)

client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="mqtt-kafka-bridge"
)

if not MQTT_USERNAME or not MQTT_PASSWORD:
    raise RuntimeError("MQTT_USERNAME and MQTT_PASSWORD must be configured")

client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)

client.on_connect = on_connect
client.on_message = on_message

while True:
    try:
        client.connect(MQTT_HOST, MQTT_PORT, 60)
        break
    except OSError as exc:
        print("[M2] Waiting for MQTT:", exc, flush=True)
        time.sleep(3)

print(f"[M2] Bridging {MQTT_TOPIC} -> Kafka {KAFKA_TOPIC}", flush=True)
client.loop_forever()
