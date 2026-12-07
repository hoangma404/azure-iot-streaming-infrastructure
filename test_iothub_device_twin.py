import json
import os
from datetime import datetime, timezone

from azure.iot.device import IoTHubDeviceClient

connection_string = os.environ.get("AZURE_IOT_DEVICE_CONNECTION_STRING")

if not connection_string:
    raise RuntimeError("Missing AZURE_IOT_DEVICE_CONNECTION_STRING")

client = IoTHubDeviceClient.create_from_connection_string(
    connection_string
)

try:
    print("Connecting to Azure IoT Hub...")
    client.connect()

    print("Reading Device Twin...")
    twin = client.get_twin()

    desired = twin.get("desired", {})
    desired_version = desired.get("$version", 0)

    config = {
        "telemetryIntervalSeconds": desired.get("telemetryIntervalSeconds"),
        "operatingMode": desired.get("operatingMode"),
        "enableCloudSync": desired.get("enableCloudSync")
    }

    print("Desired configuration received:")
    print(json.dumps(config, indent=2))

    reported = {
        **config,
        "lastProcessedDesiredVersion": desired_version,
        "configSyncStatus": "received",
        "lastConfigSync": datetime.now(timezone.utc).isoformat()
    }

    print("Reporting configuration to IoT Hub...")
    client.patch_twin_reported_properties(reported)

    print("Reported Properties updated successfully!")

except Exception as error:
    print(f"Device Twin test failed: {type(error).__name__}: {error}")
    raise

finally:
    client.disconnect()
    print("Disconnected from Azure IoT Hub.")
