# Azure IoT Streaming Platform

An end-to-end IoT data streaming platform built with **Microsoft Azure, MQTT, Apache Kafka, PySpark, Docker, K3s, and Terraform**.

The platform simulates IoT sensor devices, ingests telemetry through an MQTT-based messaging pipeline, stores raw events in Azure Blob Storage, processes data with PySpark, detects anomalies, and presents monitoring information through a Streamlit dashboard.

## 1. Project Overview

The system is deployed across two Azure virtual machines to separate the ingestion workload from the data processing workload.

| Component | Responsibility |
|---|---|
| Main VM | Runs the IoT ingestion pipeline and dashboard |
| Spark VM | Runs the PySpark processing workload |
| Azure Blob Storage | Stores raw telemetry, processed summaries, and anomalies |
| Terraform | Provisions and manages Azure infrastructure |
| Managed Identity | Provides passwordless authentication to Azure resources |

### Key features

- Simulated IoT sensors continuously publish telemetry.
- MQTT provides lightweight messaging between devices and the ingestion pipeline.
- Apache Kafka buffers and distributes incoming sensor events.
- A Python consumer stores raw telemetry in Azure Blob Storage.
- PySpark periodically processes newly available data.
- Anomaly detection identifies readings that exceed configured thresholds.
- A Streamlit dashboard displays processed data and monitoring information.
- Azure Managed Identity and RBAC provide access to Blob Storage without embedding storage account keys in the application.

## 2. System Architecture

```mermaid
flowchart TB
    subgraph MAIN["Azure Main VM"]
        GEN["IoT Sensor Generator"]
        MQTT["Mosquitto MQTT Broker"]
        BRIDGE["MQTT-to-Kafka Bridge"]
        KAFKA[("Apache Kafka")]
        CONSUMER["Kafka-to-Azure Storage Consumer"]
        DASH["Streamlit Dashboard"]

        GEN -->|"Publish telemetry"| MQTT
        MQTT -->|"Subscribe to telemetry"| BRIDGE
        BRIDGE -->|"Produce events"| KAFKA
        KAFKA -->|"Consume events"| CONSUMER
    end

    subgraph STORAGE["Azure Blob Storage"]
        RAW[("iot-raw")]
        PROCESSED[("iot-processed")]
        ANOMALIES[("iot-anomalies")]
    end

    subgraph SPARK["Azure Spark VM"]
        SPARK_APP["PySpark Processor"]
    end

    CONSUMER -->|"Write raw JSONL"| RAW
    RAW -->|"Poll and read new data"| SPARK_APP
    SPARK_APP -->|"Write summaries"| PROCESSED
    SPARK_APP -->|"Write anomaly records"| ANOMALIES

    PROCESSED --> DASH
```

### Data flow

1. **Data generation:** The generator simulates sensor devices and publishes telemetry over MQTT.
2. **Message ingestion:** Mosquitto receives sensor messages. The MQTT-to-Kafka bridge forwards them to Kafka.
3. **Message buffering:** Kafka stores incoming events in the `iot-sensor-data` topic.
4. **Raw data storage:** The storage consumer reads Kafka records and writes JSONL batches to the `iot-raw` Blob container.
5. **Stream processing:** The Spark processor periodically polls raw data and processes records using PySpark.
6. **Anomaly detection:** The processor evaluates sensor readings against configured thresholds.
7. **Visualization:** The Streamlit dashboard reads processed summaries from the `iot-processed` Blob container and displays monitoring information.

**Processing model:** This implementation uses periodic polling and micro-batch processing. It is not an Apache Spark Structured Streaming implementation.

## 3. Infrastructure Architecture

The Azure infrastructure is separated into two virtual machines.

| Property | Main VM | Spark VM |
|---|---|---|
| Operating system | Ubuntu 22.04 | Ubuntu 22.04 |
| VM size | Standard_B2as_v2 | Standard_B4as_v2 |
| vCPU | 2 | 4 |
| Memory | 8 GiB | 16 GiB |
| Container platform | K3s and Docker | Docker Compose |
| Main workload | MQTT, Kafka, bridge, storage consumer, dashboard | PySpark processor |
| Authentication | System-assigned Managed Identity | System-assigned Managed Identity |

Both VMs are connected to the same Azure Virtual Network and use private networking for communication where required.


### Spark Resource Allocation

The Spark processor runs with the following Docker resource limits:

| Resource | Limit |
|---|---:|
| CPU | 3.5 cores |
| Memory | 12 GiB |
| Network mode | Host |
| Restart policy | Unless stopped |

These limits constrain the Spark workload to a portion of the Spark VM's available resources.

### Azure Storage

The platform uses an Azure Storage Account with the following Blob containers:

| Container | Purpose |
|---|---|
| `iot-raw` | Raw sensor telemetry in JSONL format |
| `iot-processed` | Processed summaries and sensor state |
| `iot-anomalies` | Detected anomaly records |

### Identity and access management

Both virtual machines use system-assigned Managed Identities.

The assigned Azure role is `Storage Blob Data Contributor`, scoped to the Storage Account.

The Storage Account has Shared Key Authorization disabled. Applications use Microsoft Entra ID authentication through Azure Identity and `DefaultAzureCredential`.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud infrastructure |
| Terraform | Infrastructure as Code |
| Ubuntu 22.04 | VM operating system |
| Docker | Application containerization |
| K3s / Kubernetes | Container orchestration on the Main VM |
| Docker Compose | Standalone application deployment |
| Python | Sensor generator and integration services |
| Eclipse Mosquitto | MQTT message broker |
| Apache Kafka | Event buffering and message distribution |
| PySpark | Micro-batch data processing |
| Azure Blob Storage | Object storage |
| Azure Identity | Managed Identity authentication |
| Streamlit | Monitoring dashboard |
| PowerShell | Local infrastructure management automation |

## 5. Repository Structure
azure-iot-streaming-infrastructure/
|
+-- README.md
+-- .env.example
+-- .gitignore
+-- .gitattributes
|
+-- main.tf
+-- versions.tf
+-- providers.tf
+-- variables.tf
+-- network.tf
+-- compute.tf
+-- storage.tf
+-- access.tf
+-- update-my-ip.ps1
|
+-- services/
|   +-- generator/
|   |   +-- data_generator.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- mqtt-bridge/
|   |   +-- mqtt_to_kafka.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- storage-consumer/
|   |   +-- kafka_to_azure.py
|   |   +-- common.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- spark-processor/
|   |   +-- spark_processor.py
|   |   +-- common.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- dashboard/
|       +-- dashboard.py
|       +-- common.py
|       +-- Dockerfile
|       +-- requirements.txt
|
+-- messaging/
|   +-- mosquitto/
|       +-- config/
|           +-- aclfile
|           +-- mosquitto.conf
|
+-- deployments/
    +-- docker-compose/
        +-- dashboard-compose.yaml
        +-- spark-compose.yaml

### Service responsibilities

| Service | Responsibility |
|---|---|
| `generator` | Simulates IoT sensors and publishes telemetry |
| `mqtt-bridge` | Transfers MQTT messages into Kafka |
| `storage-consumer` | Consumes Kafka records and writes raw data to Blob Storage |
| `spark-processor` | Processes raw telemetry and detects anomalies |
| `dashboard` | Visualizes processed summaries and monitoring information |

## 6. Application Configuration

The `.env.example` file documents the main environment variables used by the application.

Important configuration parameters include:

| Variable | Purpose |
|---|---|
| `MQTT_HOST` | MQTT broker hostname |
| `MQTT_PORT` | MQTT broker port |
| `KAFKA_BOOTSTRAP` | Kafka bootstrap address |
| `KAFKA_TOPIC` | Kafka topic name |
| `RAW_CONTAINER` | Raw telemetry container |
| `PROCESSED_CONTAINER` | Processed data container |
| `ANOMALY_CONTAINER` | Anomaly data container |
| `PROCESS_INTERVAL` | Spark polling interval |
| `ACTIVE_WINDOW_MINUTES` | Processing window |
| `TEMPERATURE_ALERT_THRESHOLD` | Temperature anomaly threshold |
| `VIBRATION_ALERT_THRESHOLD` | Vibration anomaly threshold |

Actual deployment configuration should be supplied through the environment or deployment platform. Do not commit real credentials or production `.env` files.

## 7. Processing Configuration

The current demonstration configuration uses:

| Parameter | Value |
|---|---:|
| Simulated sensors | 100 |
| Sensor publishing interval | 2 seconds |
| Storage batch size | 250 records |
| Storage flush interval | 5 seconds |
| Spark polling interval | 15 seconds |
| Active processing window | 5 minutes |
| Temperature alert threshold | 40 |
| Vibration alert threshold | 1.0 |
| Dashboard refresh interval | 5 seconds |

These values are configurable and can be adjusted according to the workload and available VM resources.

## 8. Docker Image Builds

Build each application image from the repository root.

Examples:

```powershell
docker build -t iot-generator:1.0 ./services/generator

docker build -t iot-mqtt-bridge:1.0 ./services/mqtt-bridge

docker build -t iot-storage-consumer:1.0 ./services/storage-consumer

docker build -t iot-spark-processor:1.0 ./services/spark-processor

docker build -t iot-dashboard:1.0 ./services/dashboard
```

The Docker Compose deployment files reference prebuilt images. Build or import the corresponding image on the target VM before starting a service.

For the standalone Spark processor:

```powershell
docker compose -f deployments/docker-compose/spark-compose.yaml config
```

For the standalone dashboard:

```powershell
docker compose -f deployments/docker-compose/dashboard-compose.yaml config
```

These commands validate Compose configuration; they do not start containers.

## 9. Terraform Infrastructure Management

Terraform manages the Azure infrastructure layer, including:

- Resource Group
- Virtual Network and subnet
- Network Security Groups and security rules
- Network interfaces and public IP addresses
- Main and Spark virtual machines
- Storage Account and Blob containers
- Managed Identities and RBAC role assignments

### Prerequisites

Install:

- Terraform CLI
- Azure CLI
- Git
- PowerShell

You also need an Azure subscription, permission to manage the required resources, and SSH public keys.

### Initialize and validate

```powershell
az login

az account show --output table

terraform init

terraform fmt -check

terraform validate
```

Select the intended Azure subscription before running infrastructure operations.

az account set --subscription "<SUBSCRIPTION_ID>"
az account show --output table

### Review infrastructure changes

```powershell
terraform plan
```

To create a saved plan:

```powershell
terraform plan -out=tfplan

terraform show tfplan
```

Apply only after reviewing the proposed changes:

```powershell
terraform apply tfplan
```

Never apply a plan without understanding resource creation, updates, deletion, or replacement.

### Dynamic client IP management

The `update-my-ip.ps1` script updates the allowed client IP configuration and generates a Terraform plan.

Run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

.\update-my-ip.ps1
```

The script does not automatically execute `terraform apply`. Review the generated plan before applying it.

### Terraform files

| File | Responsibility |
|---|---|
| `main.tf` | Resource Group |
| `versions.tf` | Terraform and provider version constraints |
| `providers.tf` | AzureRM provider configuration |
| `variables.tf` | Input variables and validation |
| `network.tf` | Networking, NSGs, public IPs, and NICs |
| `compute.tf` | Virtual machines |
| `storage.tf` | Storage Account and Blob containers |
| `access.tf` | Managed Identity and RBAC assignments |

## 10. Security Considerations

The project applies the following security practices:

- SSH authentication uses public keys.
- SSH access is restricted by Network Security Group rules.
- MQTT uses authentication and ACL-based topic permissions.
- External MQTT access uses TLS.
- Azure Managed Identities and RBAC are configured for VM-based Blob Storage access.
- Azure RBAC controls storage permissions.
- Storage Account Shared Key Authorization is disabled.
- Storage traffic uses HTTPS.
- Terraform state, variable files, and saved plans are excluded from Git.
- Private keys, certificates, passwords, and production environment files must not be committed.

**Important:** The Mosquitto configuration references runtime files such as `passwordfile` and TLS certificates. These files must be provisioned securely on the target VM and are intentionally not included in this repository.

## 11. Cost Management

The Azure virtual machines can be deallocated when the platform is not in use.

Deallocate the Main VM:

```powershell
az vm deallocate `
  --resource-group <RESOURCE_GROUP> `
  --name <MAIN_VM_NAME>
```

Deallocate the Spark VM:

```powershell
az vm deallocate `
  --resource-group <RESOURCE_GROUP> `
  --name <SPARK_VM_NAME>
```

Start them again when needed:

```powershell
az vm start `
  --resource-group <RESOURCE_GROUP> `
  --name <MAIN_VM_NAME>
```

```powershell
az vm start `
  --resource-group <RESOURCE_GROUP> `
  --name <SPARK_VM_NAME>
```

Deallocating a VM stops its compute billing, but disks, storage, public IPs, and other associated resources may continue to incur charges.

Always review actual Azure cost and usage information.

## 12. Project Scope and Deployment Status

The repository currently contains:

- Terraform infrastructure configuration.
- Five application services and their Dockerfiles.
- Mosquitto broker configuration and ACL rules.
- Docker Compose configurations for the Spark processor and dashboard.
- Environment variable examples and Git security exclusions.

The current deployment architecture uses K3s for the Main VM ingestion services, a standalone Docker deployment for the Main VM dashboard, and Docker Compose for the Spark VM processor.

Kubernetes deployment manifests are not yet maintained in this repository.
The current K3s deployment was configured separately. Older staging
manifests are not included because their images, secrets, and configuration
require review and updates before reuse.


---

**Project:** Azure IoT Streaming Platform
**Cloud Provider:** Microsoft Azure
**Infrastructure as Code:** Terraform
**Application Runtime:** Docker, K3s, Docker Compose
**Data Processing:** Apache Kafka and PySpark