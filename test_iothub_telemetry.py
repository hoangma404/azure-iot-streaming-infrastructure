import json
import os
from datetime import datetime, timezone

from azure.iot.device import IoTHubDeviceClient, Message

connection_string = os.environ.get("AZURE_IOT_DEVICE_CONNECTION_STRING")

if not connection_string:
    raise RuntimeError("Missing AZURE_IOT_DEVICE_CONNECTION_STRING")

client = IoTHubDeviceClient.create_from_connection_string(
    connection_string
)

payload = {
    "deviceId": "gateway-01",
    "messageType": "connection-test",
    "sequence": 1,
    "timestamp": datetime.now(timezone.utc).isoformat()
}

message = Message(json.dumps(payload))
message.content_type = "application/json"
message.content_encoding = "utf-8"

try:
    print("Connecting to Azure IoT Hub...")
    client.connect()

    print("Sending one telemetry message...")
    client.send_message(message)

    print("Telemetry sent successfully!")
    print(json.dumps(payload, indent=2))

except Exception as error:
    print(f"Telemetry test failed: {type(error).__name__}: {error}")
    raise

finally:
    client.disconnect()
    print("Disconnected from Azure IoT Hub.")
