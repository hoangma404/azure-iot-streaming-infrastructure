# Nền tảng truyền dữ liệu IoT trên Azure

Nền tảng truyền dữ liệu IoT đầu cuối được xây dựng bằng **Microsoft
Azure, MQTT (EMQX), Apache Kafka, Apache Spark Structured Streaming,
Delta Lake, Docker, K3s và Terraform**.

Nền tảng mô phỏng các thiết bị cảm biến IoT, tiếp nhận dữ liệu đo lường
thông qua luồng truyền tin dựa trên MQTT, đệm sự kiện trong cụm Kafka
3 node, xử lý dữ liệu bằng Spark Structured Streaming, lưu trữ theo mô
hình Lakehouse Medallion (Bronze / Silver / Gold) bằng Delta Lake trên
Azure Data Lake Storage Gen2, phát hiện dữ liệu bất thường, cách ly dữ
liệu lỗi (Quarantine) và hiển thị thông tin giám sát thông qua dashboard
Streamlit.

**Mục tiêu:** minh họa pipeline telemetry đầu cuối, phân tán trên 4 Azure
Subscription (8 VM, 16 vCPU), được nâng cấp từ phiên bản v1 (2 VM,
Mosquitto, Blob Storage, Spark polling) lên mức tải mục tiêu 15.000
msg/s qua MQTT. Dự án không khẳng định exactly-once đầu-cuối; xem mục 14
để biết phạm vi và hạn chế đã đo.

## 1. Tổng quan dự án

Hệ thống hiện có một cụm K3s 7 node trải trên 4 Azure Subscription, cùng
một VM tạo tải (`vm-loadgen`) nằm ngoài cụm. `vm-edge` là K3s Server và
là VM duy nhất có Public IP. IoT Sensor Generator chạy trên `vm-loadgen`
(hoặc máy của người dùng) và gửi telemetry đến EMQX qua MQTT; Generator
không chạy trong Kubernetes.

| Thành phần | Trách nhiệm |
|---|---|
| `vm-edge` (Sub 1) | K3s Server (`workload=edge`); chạy EMQX, MQTT-to-Kafka Bridge, Streamlit Dashboard và Kafbat UI trong namespace `iot-streaming`. |
| `vm-loadgen` (Sub 1) | Chạy Generator và `run-benchmark`; không thuộc cụm K3s, chỉ bật khi kiểm thử. |
| `vm-kafka-1..3` (Sub 2, 3) | K3s Agent (`workload=kafka`); mỗi VM chạy một Kafka broker kiêm controller (KRaft) trên Data Disk 64 GB. |
| `vm-spark-1..3` (Sub 3, 4) | K3s Agent (`workload=spark`); chạy Spark Master, 3 Spark Worker và Spark Driver. |
| Azure Data Lake Storage Gen2 | Lưu các bảng Delta Bronze / Silver / Gold, checkpoint của Spark. |
| Terraform | Khởi tạo và quản lý hạ tầng Azure. |
| Service Principal / SAS Token | Xác thực truy cập ADLS Gen2 từ Spark và Dashboard thông qua K8s Secret. |

### Các tính năng chính

-   Generator đa tiến trình mô phỏng cảm biến và gửi dữ liệu đo lường
    đến EMQX qua MQTT (Mode A). Generator cũng hỗ trợ bắn thẳng vào
    Kafka (Mode B) nhưng chế độ này không nằm trong phạm vi benchmark.
-   EMQX nhận thông điệp; 3 bản sao của MQTT-to-Kafka Bridge cùng đăng ký
    theo Shared Subscription và đẩy dữ liệu thô vào Kafka.
-   Apache Kafka 3 node KRaft (12 partitions, `replication.factor=3`,
    `min.insync.replicas=2`) đệm và phân phối các sự kiện đầu vào.
-   Spark Structured Streaming (Standalone, 1 Master + 3 Worker) đọc
    trực tiếp từ Kafka và ghi đồng thời các tầng Bronze, Silver, Gold
    trong mỗi micro-batch (`foreachBatch`).
-   Cơ chế phát hiện bất thường xác định các giá trị đo vượt quá ngưỡng
    đã cấu hình; bản ghi JSON lỗi được tách sang Quarantine.
-   Bảng Gold được cập nhật bằng Delta `MERGE INTO` (ACID); CronJob định
    kỳ chạy `OPTIMIZE` và `VACUUM`.
-   Dashboard Streamlit đọc trực tiếp các bảng Gold bằng `delta-rs`,
    hiển thị KPI Throughput / Batch Duration / Lag, Top-30 thiết bị và
    tab Delta Time Travel.
-   Có thể chạy toàn bộ pipeline trên máy cục bộ bằng
    `docker-compose.local.yml`, không cần Azure.

### Bắt đầu cho người mới

-   **Chạy local:** cần Docker; xem mục 8 (`docker-compose.local.yml`).
    Không cần tài khoản Azure.
-   **Chạy Generator:** Python 3.11 và dependencies trong
    `services/generator/requirements.txt`. Cấu hình biến môi trường cho
    process; source không tự nạp `.env`. Mặc định trong `.env.example` là
    MQTT local không TLS, không dùng trực tiếp cho kết nối tới `vm-edge`.
-   **Triển khai ứng dụng:** cần quyền truy cập cụm K3s và `kubectl`
    context đã được người vận hành xác minh. Secret `adls-credentials`,
    `ghcr-credentials` và `mqtt-bridge-credentials` phải được cung cấp an
    toàn trước khi triển khai.
-   **Build image:** cần Docker; CI build cả bốn service nhưng chỉ push
    lên GHCR khi push branch `main`. Build không đồng nghĩa với deploy.
-   **Quản lý hạ tầng:** Terraform/Azure CLI và quy trình review plan
    được thực hiện riêng, không thuộc CD.

Để tìm hiểu Lakehouse, mạng liên Subscription và kết quả benchmark, dùng
các liên kết tài liệu ở mục 14. Không chạy Generator trong Kubernetes.

## 2. Kiến trúc hệ thống

``` mermaid
flowchart TB
    subgraph LOADGEN["vm-loadgen · Sub 1 (ngoài cụm K3s)"]
        GEN["IoT Sensor Generator<br/>đa tiến trình"]
    end

    subgraph EDGE["vm-edge · K3s Server · workload=edge"]
        EMQX["EMQX 5.8<br/>MQTT Broker"]
        BRIDGE["MQTT-to-Kafka Bridge<br/>3 replicas · Shared Subscription"]
        DASH["Streamlit Dashboard<br/>delta-rs"]
        KUI["Kafbat UI"]
    end

    subgraph KAFKAC["3 VM · workload=kafka (Sub 2, 3)"]
        KAFKA[("Apache Kafka KRaft<br/>3 brokers · 12 partitions · RF=3")]
    end

    subgraph SPARKC["3 VM · workload=spark (Sub 3, 4)"]
        MASTER["Spark Master"]
        WORKERS["3 Spark Workers"]
        DRIVER["Spark Driver<br/>Structured Streaming"]
        MAINT["CronJob maintenance<br/>OPTIMIZE · VACUUM"]
    end

    subgraph ADLS["Azure Data Lake Storage Gen2 · filesystem lakehouse"]
        BRONZE[("Bronze<br/>iot_raw")]
        SILVER[("Silver<br/>iot_cleaned · iot_anomalies · iot_quarantine")]
        GOLD[("Gold<br/>device_metrics_1m · device_latest_state · pipeline_kpi")]
    end

    GEN -->|"MQTT · TLS NodePort 31884"| EMQX
    EMQX -->|"Subscribe to telemetry"| BRIDGE
    BRIDGE -->|"Produce events"| KAFKA
    KUI -.->|"Monitor"| KAFKA
    KAFKA -->|"Read stream (10-15s)"| DRIVER
    DRIVER --> MASTER
    MASTER --> WORKERS
    WORKERS --> BRONZE
    WORKERS --> SILVER
    WORKERS --> GOLD
    MAINT -.->|"Compaction"| GOLD
    GOLD -->|"delta-rs"| DASH
```

### Luồng dữ liệu

1.  **Tạo dữ liệu:** Generator mô phỏng các thiết bị cảm biến và gửi dữ
    liệu đo lường qua MQTT đến topic `iot/sensors/data`.
2.  **Tiếp nhận thông điệp:** EMQX nhận thông điệp từ cảm biến. Ba bản
    sao MQTT-to-Kafka Bridge cùng đăng ký theo Shared Subscription và
    chuyển tiếp nguyên bản thông điệp (raw bytes) đến Kafka.
3.  **Đệm thông điệp:** Kafka lưu các sự kiện đầu vào trong topic
    `iot-sensor-data` (12 partitions, `replication.factor=3`,
    `min.insync.replicas=2`, nén LZ4, lưu giữ 2 giờ).
4.  **Xử lý dữ liệu:** Spark Structured Streaming đọc trực tiếp từ Kafka
    theo micro-batch (`PROCESS_INTERVAL` giây, tối đa
    `MAX_OFFSETS_PER_TRIGGER` bản ghi mỗi batch). Mỗi batch được đọc một
    lần rồi ghi đồng thời các tầng Bronze, Silver, Gold.
5.  **Lưu trữ theo Medallion:** Bronze giữ dữ liệu thô kèm metadata
    Kafka; Silver giữ dữ liệu đã làm sạch, bản ghi bất thường và bản ghi
    bị cách ly; Gold giữ các bảng tổng hợp phục vụ Dashboard.
6.  **Phát hiện bất thường:** Processor đánh giá các giá trị cảm biến
    dựa trên những ngưỡng đã cấu hình; bản ghi không parse được theo
    schema được đưa vào Quarantine.
7.  **Trực quan hóa:** Dashboard Streamlit đọc các bảng Gold bằng
    `delta-rs` (không cần Spark) và hiển thị ba tab: Giám sát realtime,
    Xu hướng theo phút và Lakehouse Time Travel.
8.  **Bảo trì:** Kubernetes CronJob chạy mỗi giờ để `OPTIMIZE` (Z-ORDER
    theo `device_id`) và `VACUUM` với thời gian giữ lại 24 giờ.

**Mô hình xử lý:** Phiên bản triển khai này sử dụng Apache Spark
Structured Streaming với `foreachBatch`; các bảng Gold dùng Delta
`MERGE INTO` để upsert có giao dịch ACID, trạng thái đọc Kafka được lưu
bằng checkpoint trên ADLS Gen2. Tài liệu này không khẳng định
exactly-once đầu-cuối: Bridge cấu hình Kafka Producer `acks=1` và Spark
đọc Kafka với `failOnDataLoss=false`.

## 3. Kiến trúc hạ tầng

Hạ tầng Azure được phân tách thành 8 máy ảo trên 4 Azure Subscription
(Azure for Students, tối đa 4 vCPU mỗi Subscription). Bảy VM tạo thành
**một** cụm K3s duy nhất; `vm-loadgen` là VM độc lập. Namespace
`iot-streaming` được tạo một lần trên cụm này.

| Thuộc tính | Giá trị |
|---|---|
| Hệ điều hành | Ubuntu 22.04 |
| Kích thước VM | `Standard_B2as_v2` (tất cả 8 VM) |
| vCPU | 2 mỗi VM, tổng 16 |
| Bộ nghớ | 8 GiB mỗi VM, tổng 64 GiB |
| Region | `eastasia` |
| Nền tảng container | K3s (1 Server + 6 Agent) |
| Namespace | `iot-streaming` |
| Xác thực ADLS Gen2 | Service Principal (OAuth2) hoặc SAS Token |

| Subscription | Stack Terraform | VNet / Subnet | VM | Data Disk | Public IP |
|---|---|---|---|---|---|
| Sub 1 | `sub1-edge-lakehouse` | `10.10.0.0/16` · `10.10.1.0/24` | `vm-edge`, `vm-loadgen` + ADLS Gen2 | Không | 1 Static IP trên `vm-edge` |
| Sub 2 | `sub2-kafka-ab` | `10.20.0.0/16` · `10.20.1.0/24` | `vm-kafka-1`, `vm-kafka-2` | 2 × 64 GB | Không |
| Sub 3 | `sub3-kafka-c-spark-1` | `10.30.0.0/16` · `10.30.1.0/24` | `vm-kafka-3`, `vm-spark-1` | 1 × 64 GB | Không |
| Sub 4 | `sub4-spark-23` | `10.40.0.0/16` · `10.40.1.0/24` | `vm-spark-2`, `vm-spark-3` | Không | Không |

Các VNet được nối với nhau bằng VNet Peering full-mesh (6 cặp) hoặc
WireGuard mesh dự phòng (`10.99.0.0/24`, UDP `51820`) khi Tenant không
cho phép Peering. K3s dùng Pod CIDR `10.244.0.0/16` và Service CIDR
`10.245.0.0/16`. NSG của `vm-edge` chỉ mở các cổng `22`, `31884` và
`32006` cho các CIDR trong `allowed_client_cidrs`. Hướng dẫn chi tiết
nằm trong [docs/multi-sub-networking.md](docs/multi-sub-networking.md).

### Phân bổ tài nguyên

Các workload trên Kubernetes hiện khai báo:

| Workload | Request (CPU / RAM) | Limit (CPU / RAM) | Ghi chú |
|---|---|---|---|
| EMQX | 250m / 512 MiB | 1 / 1536 MiB | 1 pod trên `vm-edge`, tắt persistence |
| Dashboard | 200m / 512 MiB | 1000m / 1536 MiB | container port `8501`, NodePort `32006` |
| Kafka broker | - | - | JVM heap `-Xms2048m -Xmx2048m`, PVC 60 GiB |
| Spark Master | 250m / 512 MiB | 500m / 1 GiB | UI `:8080` |
| Spark Worker (3 bản sao) | 500m / 2 GiB | 1800m / 5632 MiB | `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=5g` |
| Spark Driver | 250m / 1 GiB | 1000m / 2560 MiB | `--driver-memory 1200m` |
| CronJob maintenance | 250m / 1 GiB | 1000m / 2560 MiB | chạy mỗi giờ (`0 * * * *`) |

Spark Driver chạy với `spark.executor.instances=3`,
`spark.executor.cores=2`, `spark.executor.memory=4g`,
`spark.cores.max=6` và `spark.sql.shuffle.partitions=12`. Manifest đặt
`PROCESS_INTERVAL=15` giây và `MAX_OFFSETS_PER_TRIGGER=300000`.

### Azure Data Lake Storage Gen2

Nền tảng sử dụng một Storage Account bật Hierarchical Namespace
(`is_hns_enabled = true`), access tier `Hot`, TLS tối thiểu `TLS1_2`, có
Lifecycle Policy xóa dữ liệu sau `retention_days` (mặc định 7 ngày). Tên
Storage Account được đặt qua biến `storage_account_name` (ví dụ trong
file mẫu: `stiotlakehouse2026lan`) và dữ liệu nằm trong filesystem
`lakehouse`:

| Đường dẫn | Mục đích |
|---|---|
| `bronze/iot_raw` | Dữ liệu thô và metadata Kafka (`partition`, `offset`, `kafka_timestamp`). |
| `silver/iot_cleaned` | Dữ liệu đo lường đã parse theo schema. |
| `silver/iot_anomalies` | Các bản ghi bất thường được phát hiện. |
| `silver/iot_quarantine` | Các bản ghi lỗi bị cách ly. |
| `gold/device_metrics_1m` | Tổng hợp theo cửa sổ 1 phút. |
| `gold/device_latest_state` | Trạng thái mới nhất của từng thiết bị (`MERGE`). |
| `gold/pipeline_kpi` | KPI mỗi micro-batch: throughput, batch duration, chất lượng dữ liệu. |
| `_checkpoints` | Checkpoint của Spark Structured Streaming. |

Schema chi tiết của các bảng nằm trong
[docs/lakehouse-medallion.md](docs/lakehouse-medallion.md).

### Quản lý danh tính và quyền truy cập

Spark và Dashboard xác thực với ADLS Gen2 thông qua Kubernetes Secret
`adls-credentials` trong namespace `iot-streaming`, theo một trong hai
chế độ (biến `AZURE_AUTH_MODE`):

-   `oauth` (khuyến nghị): Service Principal với `AZURE_TENANT_ID`,
    `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`. Service Principal cần vai
    trò `Storage Blob Data Contributor` ở phạm vi Storage Account; vai
    trò này được gán riêng, không do các stack Terraform mới tạo.
-   `sas`: dùng `AZURE_STORAGE_SAS_TOKEN` khi Microsoft Entra ID không
    cho phép tạo Service Principal.

Biến Terraform `shared_access_key_enabled` mặc định là `true` để cho
phép phương án SAS; đặt `false` nếu chỉ dùng OAuth. Ứng dụng không nhúng
Storage Account Key; không commit giá trị thật của các Secret này.

## 4. Công nghệ sử dụng

| Công nghệ | Mục đích |
|---|---|
| Microsoft Azure | Hạ tầng đám mây. |
| Terraform | Hạ tầng dưới dạng mã (Infrastructure as Code). |
| Ubuntu 22.04 | Hệ điều hành máy ảo. |
| Docker | Đóng gói ứng dụng trong container. |
| K3s / Kubernetes | Điều phối container trên cụm K3s 7 node. |
| Docker Compose | Môi trường phát triển cục bộ (`docker-compose.local.yml`). |
| Python | Chương trình tạo dữ liệu cảm biến và các dịch vụ tích hợp. |
| EMQX 5.8 | MQTT message broker. |
| Apache Kafka 4.0 (Strimzi) | Đệm sự kiện và phân phối thông điệp, 3 node KRaft. |
| Kafbat UI | Theo dõi broker, partition và lag của Kafka. |
| Apache Spark (Structured Streaming) | Xử lý dữ liệu streaming theo micro-batch trên Spark Standalone. |
| Delta Lake | Định dạng bảng có ACID, MERGE, Time Travel cho Lakehouse. |
| Azure Data Lake Storage Gen2 | Lưu trữ Lakehouse (HNS, Hot). |
| delta-rs (`deltalake`) | Dashboard đọc bảng Delta không cần Spark. |
| Streamlit | Dashboard giám sát. |
| WireGuard | Nối mạng liên Subscription dự phòng. |
| PowerShell | Tự động hóa quản lý hạ tầng cục bộ. |

## 5. Cấu trúc repository

``` text
azure-iot-streaming-infrastructure/
|
+-- README.md
+-- plan.md
+-- phan_viec.md
+-- .env.example
+-- .gitignore
+-- .gitattributes
+-- docker-compose.local.yml
|
+-- .github/
|   +-- workflows/
|       +-- ci.yml
|       +-- cd.yml
|
+-- infra/
|   +-- modules/
|   |   +-- vnet/
|   |   +-- vm-node/
|   |   +-- adls-lakehouse/
|   +-- stacks/
|   |   +-- sub1-edge-lakehouse/
|   |   +-- sub2-kafka-ab/
|   |   +-- sub3-kafka-c-spark-1/
|   |   +-- sub4-spark-23/
|   |   +-- network-peering/
|   +-- legacy/                (Terraform của kiến trúc v1, kèm IoT Hub)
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
|   +-- spark-processor/
|   |   +-- spark_processor.py
|   |   +-- maintenance.py
|   |   +-- common.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- dashboard/
|   |   +-- dashboard.py
|   |   +-- common.py
|   |   +-- Dockerfile
|   |   +-- requirements.txt
|   |
|   +-- legacy/                (không thuộc kiến trúc đang hoạt động)
|       +-- iot-hub-bridge/
|       +-- storage-consumer/
|       +-- test_iothub_device_twin.py
|       +-- test_iothub_telemetry.py
|
+-- scripts/
|   +-- check-student-subs.ps1
|   +-- cluster-power.ps1
|   +-- cluster-nodes.example.json
|   +-- run-benchmark.ps1
|   +-- run-benchmark.sh
|   +-- update-my-ip.ps1
|   +-- test_mqtt_tls.py
|
+-- deployments/
|   +-- k3s/
|   |   +-- install-server.sh
|   |   +-- install-agent.sh
|   |   +-- wireguard-fallback/
|   +-- kubernetes/
|   |   +-- base/              (namespace, StorageClass, secrets-template)
|   |   +-- emqx/
|   |   +-- mqtt-bridge/
|   |   +-- kafka/             (kafka.yaml, kafka-topic.yaml, kafbat-ui.yaml)
|   |   +-- spark/             (master, worker, driver, maintenance CronJob)
|   |   +-- dashboard/
|   |   +-- legacy-mosquitto/  (v1, giữ để đối chiếu)
|   |   +-- legacy-storage-consumer/
|   +-- legacy-docker-compose/
|       +-- dashboard-compose.yaml
|       +-- spark-compose.yaml
|
+-- docs/
|   +-- lakehouse-medallion.md
|   +-- multi-sub-networking.md
|   +-- benchmark-report.md
|   +-- images/benchmark/
|   +-- architecture.md        (v1)
|   +-- kubernetes-deployment.md (v1)
|   +-- ci-cd.md               (v1)
|   +-- operations.md          (v1)
|
+-- Report/                    (báo cáo LaTeX)
```

### Trách nhiệm của bốn dịch vụ đang hoạt động

| Dịch vụ | Trách nhiệm |
|---|---|
| `generator` | Mô phỏng cảm biến IoT đa tiến trình và gửi dữ liệu đo lường (MQTT hoặc Kafka trực tiếp). |
| `mqtt-bridge` | Chuyển tiếp thông điệp MQTT vào Kafka. |
| `spark-processor` | Xử lý luồng dữ liệu từ Kafka, ghi Bronze / Silver / Gold, phát hiện bất thường; `maintenance.py` chạy `OPTIMIZE` và `VACUUM`. |
| `dashboard` | Trực quan hóa các bảng Gold và thông tin giám sát bằng `delta-rs`. |

IoT Hub Bridge, Storage Consumer, Mosquitto và các tệp Terraform của
kiến trúc v1 vẫn còn trong repository trong các thư mục `legacy`; chúng
không thuộc kiến trúc đang hoạt động.

## 6. Cấu hình ứng dụng

Tệp `.env.example` mô tả các biến môi trường chính được ứng dụng sử
dụng.
Các Python service đọc trực tiếp process environment; source không tự
nạp `.env`. File mẫu là tài liệu tham khảo, không phải secret store.

Các tham số cấu hình quan trọng bao gồm:

| Biến | Mục đích |
|---|---|
| `MQTT_HOST` | Hostname của MQTT broker. |
| `MQTT_PORT` | Cổng MQTT broker. |
| `MQTT_SHARE_GROUP` | Tên nhóm Shared Subscription của Bridge (mặc định `iot-bridge`). |
| `KAFKA_BOOTSTRAP` | Địa chỉ Kafka bootstrap. |
| `KAFKA_TOPIC` | Tên Kafka topic. |
| `KAFKA_LINGER_MS`, `KAFKA_BATCH_SIZE`, `KAFKA_COMPRESSION_TYPE`, `KAFKA_ACKS` | Tham số Kafka Producer của Bridge và Generator (mặc định 20, 131072, `lz4`, 1). |
| `GENERATOR_MODE` | `mqtt` (Mode A) hoặc `kafka` (Mode B). |
| `TARGET_RATE`, `WORKERS`, `SENSOR_COUNT`, `DURATION_SECONDS` | Tốc độ mục tiêu (msg/s), số tiến trình, số cảm biến và thời gian chạy của Generator. |
| `ANOMALY_RATE`, `CORRUPT_RATE` | Tỷ lệ bản ghi bất thường (0.04) và bản ghi lỗi (0.005) do Generator tạo. |
| `LAKEHOUSE_BASE_PATH` | Đường dẫn gốc của Lakehouse khi chạy local (ví dụ `/lakehouse`). |
| `CHECKPOINT_BASE_PATH` | Đường dẫn checkpoint của Spark khi chạy local. |
| `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_FILESYSTEM` | Storage Account và filesystem ADLS Gen2 (mặc định `lakehouse`). |
| `AZURE_AUTH_MODE` | `oauth` hoặc `sas`. |
| `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` | Thông tin Service Principal (chế độ `oauth`). |
| `AZURE_STORAGE_SAS_TOKEN` | SAS Token (chế độ `sas`). |
| `PROCESS_INTERVAL` | Chu kỳ trigger của Spark Structured Streaming (giây). |
| `MAX_OFFSETS_PER_TRIGGER` | Số offset Kafka tối đa mỗi micro-batch. |
| `SPARK_SHUFFLE_PARTITIONS` | Số shuffle partitions của Spark. |
| `ACTIVE_WINDOW_MINUTES` | Cửa sổ xử lý. |
| `TEMPERATURE_ALERT_THRESHOLD` | Ngưỡng cảnh báo bất thường về nhiệt độ. |
| `VIBRATION_ALERT_THRESHOLD` | Ngưỡng cảnh báo bất thường về độ rung. |
| `VACUUM_RETAIN_HOURS` | Thời gian giữ lại của `VACUUM` (mặc định 24 giờ). |

Cấu hình triển khai thực tế nên được cung cấp thông qua môi trường chạy
hoặc nền tảng triển khai. Không commit thông tin xác thực thực tế hoặc
các tệp `.env` dùng cho môi trường production.

`.env.example` dùng các giá trị mặc định cho môi trường local, gồm MQTT
`localhost:1883` và không bật TLS. Generator chạy ngoài cụm cần trỏ
đến địa chỉ Public IP của `vm-edge` có thể truy cập, dùng MQTT TLS với
NodePort `31884`, `MQTT_USE_TLS=true` và đường dẫn CA certificate qua
`MQTT_CA_CERT`. Thông tin MQTT username/password phải được cấp qua môi
trường an toàn.

## 7. Cấu hình xử lý

Cấu hình hiện tại của bản demo sử dụng các giá trị sau:

| Tham số | Giá trị |
|---|---:|
| Số lượng cảm biến mô phỏng (mặc định Generator) | 1.000 |
| Tốc độ benchmark | 50 / 5.000 / 15.000 msg/s |
| Tỷ lệ bản ghi bất thường | 4% |
| Tỷ lệ bản ghi lỗi (Quarantine) | 0,5% |
| Số MQTT Bridge | 3 bản sao |
| Kafka: partitions / replication factor / min ISR | 12 / 3 / 2 |
| Kafka: thời gian lưu giữ | 2 giờ (`retention.ms=7200000`) |
| Chu kỳ trigger của Spark (Kubernetes) | 15 giây |
| Chu kỳ trigger của Spark (Compose local) | 10 giây (mặc định) |
| `maxOffsetsPerTrigger` | 300.000 |
| Spark executors | 3 × (2 cores, 4 GiB) |
| `spark.sql.shuffle.partitions` | 12 |
| Cửa sổ xử lý hoạt động | 5 phút |
| Ngưỡng cảnh báo nhiệt độ | 40 |
| Ngưỡng cảnh báo độ rung | 1.0 |
| Chu kỳ `OPTIMIZE` / `VACUUM` | Mỗi giờ; giữ lại 24 giờ |
| Chu kỳ làm mới dashboard | 10 giây (mặc định, chọn 5–60 giây) |

Các giá trị này có thể cấu hình và điều chỉnh tùy theo khối lượng công
việc cũng như tài nguyên VM hiện có.

## 8. GHCR images và Docker Compose

Workflow CI chạy khi push hoặc pull request vào `main`, hoặc khi được
kích hoạt thủ công. CI kiểm tra Python và build Docker image cho bốn
service đang hoạt động. CI cũng chạy `terraform fmt -check -recursive`,
`terraform init -backend=false` và `terraform validate` cho
`infra/legacy` và từng stack trong `infra/stacks`; không chạy
`terraform apply`.

Chỉ sự kiện push lên `main` mới đăng nhập GHCR và publish image. Pull
request vẫn chạy build nhưng không publish. Các image được gắn tag
`latest` và `sha-<commit SHA>`:

| Service | GHCR image |
|---|---|
| Dashboard | `ghcr.io/hoangma404/iot-dashboard` |
| Generator | `ghcr.io/hoangma404/iot-generator` |
| MQTT Bridge | `ghcr.io/hoangma404/iot-mqtt-bridge` |
| Spark Processor | `ghcr.io/hoangma404/iot-spark-processor` |

Generator image được CI build/publish nhưng Generator chạy ngoài
Kubernetes. Các Deployment ứng dụng trên K3s tham chiếu các image sau:

- MQTT Bridge: `ghcr.io/hoangma404/iot-mqtt-bridge:latest`
- Dashboard: `ghcr.io/hoangma404/iot-dashboard:latest`
- Spark Processor: `ghcr.io/hoangma404/iot-spark-processor:latest`
  (dùng chung cho Spark Master, Worker, Driver và CronJob maintenance)

Các Deployment ứng dụng dùng `imagePullPolicy: Always` và pull Secret
`ghcr-credentials`. EMQX (`emqx/emqx:5.8`) và Kafbat UI dùng image
upstream với `imagePullPolicy: IfNotPresent`; Kafka do Strimzi Operator
quản lý.

**Lưu ý về CD:** `.github/workflows/cd.yml` là workflow thủ công
(`workflow_dispatch`) được viết cho kiến trúc v1 (hai VM `main` và
`spark`, cập nhật qua SSH, gồm cả image `iot-storage-consumer`). Workflow
này chưa được cập nhật cho cụm K3s 7 node và CI không còn build image
Storage Consumer. Với cụm hiện tại, triển khai bằng `kubectl apply` như
mô tả ở mục 9. Terraform apply được thực hiện riêng, không thuộc CD.

Để build các image GHCR cục bộ từ thư mục gốc repository:

``` powershell
docker build -t ghcr.io/hoangma404/iot-mqtt-bridge:latest .\services\mqtt-bridge
docker build -t ghcr.io/hoangma404/iot-dashboard:latest .\services\dashboard
docker build -t ghcr.io/hoangma404/iot-generator:latest .\services\generator
docker build -t ghcr.io/hoangma404/iot-spark-processor:latest .\services\spark-processor
```

Các lệnh trên chỉ build image local; CI là quy trình publish GHCR.

### Chạy toàn bộ pipeline trên máy cục bộ

`docker-compose.local.yml` dựng pipeline thu nhỏ (EMQX, Kafka 1 node,
MQTT Bridge, Generator, Spark local, Dashboard) và ghi Lakehouse vào thư
mục `local-lakehouse/` (đã được `.gitignore`):

``` powershell
docker compose -f docker-compose.local.yml up --build -d
```

Kafbat UI nằm trong profile `tools`:

``` powershell
docker compose -f docker-compose.local.yml --profile tools up -d
```

| Dịch vụ | Cổng trên máy |
|---|---|
| EMQX (MQTT) | `1883` |
| EMQX Dashboard | `18083` |
| Kafka (bên ngoài Docker) | `9092` |
| Kafbat UI (profile `tools`) | `8088` |
| Streamlit Dashboard | `2006` (đổi bằng `DASHBOARD_PORT`; container dùng `8501`) |

Trong cấu hình local, Generator mặc định dùng 50 cảm biến, chu kỳ gửi
2 giây. Để bắn tải lớn hơn, chạy Generator trực tiếp:

``` powershell
python services\generator\data_generator.py --mode mqtt --rate 5000 --sensors 1000 --duration 60
```

Hai file Docker Compose của kiến trúc v1 (Spark và Dashboard) được giữ
tại `deployments/legacy-docker-compose/` để tham khảo, không phải cách
triển khai hiện tại.

## 9. Triển khai Kubernetes

Toàn bộ workload chạy trên **một cụm K3s** gồm `vm-edge` (Server,
`workload=edge`), 3 VM Kafka (`workload=kafka`) và 3 VM Spark
(`workload=spark`). Các Agent được gắn taint
`workload=<role>:NoSchedule`. Chạy các lệnh `kubectl` trên `vm-edge` hoặc
với context đã được xác minh (`kubectl config current-context`).

### Dựng cụm K3s

1. Tạo hạ tầng bằng Terraform (mục 10), rồi cài K3s Server trên
   `vm-edge`:

   ``` bash
   sudo bash deployments/k3s/install-server.sh --node-ip <EDGE_PRIVATE_IP> --tls-san <EDGE_PUBLIC_IP>
   ```

2. Trên mỗi VM còn lại, join cụm với vai trò `kafka` hoặc `spark`. Với
   VM Kafka, script cũng format và mount Data Disk 64 GB vào
   `/mnt/kafka-data`:

   ``` bash
   sudo bash deployments/k3s/install-agent.sh --role kafka --server-ip <EDGE_PRIVATE_IP> --token <K3S_TOKEN>
   sudo bash deployments/k3s/install-agent.sh --role spark --server-ip <EDGE_PRIVATE_IP> --token <K3S_TOKEN>
   ```

3. Xác nhận đủ 7 node `Ready`:

   ``` bash
   kubectl get nodes --show-labels
   ```

### Triển khai ứng dụng

1. Tạo namespace và StorageClass cho Kafka:

   ``` bash
   kubectl apply -f deployments/kubernetes/base/namespace.yaml
   kubectl apply -f deployments/kubernetes/base/kafka-local-storageclass.yaml
   ```

2. Tạo các Secret trong namespace `iot-streaming`. Secret không được tạo
   trong repository; xem `deployments/kubernetes/base/secrets-template.yaml`
   cho `adls-credentials` (OAuth hoặc SAS) và `ghcr-credentials`.
   `mqtt-bridge-credentials` cần hai key `MQTT_BRIDGE_USERNAME` và
   `MQTT_BRIDGE_PASSWORD`. Không đưa password, token hoặc client secret
   vào repository.
3. Cài Strimzi Operator, rồi triển khai Kafka 3 node, topic và Kafbat UI.
   Manifest `kafka.yaml` yêu cầu Strimzi theo dõi namespace
   `iot-streaming`:

   ``` bash
   kubectl create -f "https://strimzi.io/install/latest?namespace=iot-streaming" -n iot-streaming
   kubectl apply -f deployments/kubernetes/kafka/kafka.yaml
   kubectl apply -f deployments/kubernetes/kafka/kafka-topic.yaml
   kubectl apply -f deployments/kubernetes/kafka/kafbat-ui.yaml
   ```

4. Triển khai EMQX, sau đó MQTT Bridge (3 bản sao). Service
   `emqx-tls` mở cổng `8883` qua NodePort `31884`:

   ``` bash
   kubectl apply -f deployments/kubernetes/emqx/emqx.yaml
   kubectl apply -f deployments/kubernetes/mqtt-bridge/deployment.yaml
   ```

5. Triển khai cụm Spark (Master, 3 Worker, Driver) và CronJob
   maintenance. Nên áp dụng Master và Worker trước Driver:

   ``` bash
   kubectl apply -f deployments/kubernetes/spark/spark-master.yaml
   kubectl apply -f deployments/kubernetes/spark/spark-worker.yaml
   kubectl apply -f deployments/kubernetes/spark/spark-driver.yaml
   kubectl apply -f deployments/kubernetes/spark/spark-maintenance-cronjob.yaml
   ```

6. Triển khai Dashboard:

   ``` bash
   kubectl apply -f deployments/kubernetes/dashboard/deployment.yaml
   ```

   Service Dashboard khai báo NodePort `32006` và container port `8501`.
   Stack Terraform Sub 1 mở các cổng `22`, `31884` và `32006` trên NSG
   của `vm-edge` cho các CIDR trong `allowed_client_cidrs`; xác minh NSG,
   firewall và đường truy cập trước khi dựa vào truy cập từ bên ngoài VM.

Spark UI và Kafbat UI không được mở ra Internet; truy cập qua SSH port
forwarding hoặc `kubectl port-forward`:

``` bash
kubectl -n iot-streaming port-forward svc/spark-master 8080:8080
kubectl -n iot-streaming port-forward svc/kafbat-ui 8088:8080
```

Không chạy Generator trong Kubernetes. Trình tự trên phản ánh quan hệ
namespace, cấu hình, Secret/PVC và các dịch vụ được khai báo; cần xác
nhận image, quyền truy cập ADLS Gen2 và các prerequisite bên ngoài trước
khi triển khai workload. Các manifest Mosquitto và Storage Consumer của
kiến trúc v1 nằm trong `deployments/kubernetes/legacy-*` và không được
áp dụng cho cụm hiện tại.

## 10. Quản lý hạ tầng bằng Terraform

Terraform quản lý lớp hạ tầng Azure, bao gồm:

-   Resource Group cho từng Subscription.
-   Virtual Network và subnet (module `vnet`).
-   Network Security Group, các quy tắc bảo mật và IP công khai.
-   Network interface, 8 máy ảo và Data Disk của Kafka (module `vm-node`).
-   Lịch Auto-Shutdown hằng ngày lúc 23:00 cho từng VM.
-   Storage Account ADLS Gen2, filesystem `lakehouse` và Lifecycle Policy
    (module `adls-lakehouse`).
-   VNet Peering giữa 4 VNet (stack `network-peering`).

CI chỉ kiểm tra định dạng và tính hợp lệ của Terraform. CI/CD không chạy
`terraform apply`; thao tác apply được thực hiện riêng sau khi xem xét
plan.

### Điều kiện tiên quyết

Cài đặt:

-   Terraform CLI.
-   Azure CLI.
-   Git.
-   PowerShell.

Bạn cũng cần có Azure subscription, quyền quản lý các tài nguyên cần
thiết và SSH public key.

Mỗi stack trong `infra/stacks` dùng state cục bộ (không khai báo remote
backend); `*.tfstate`, `*.tfvars` và thư mục `.terraform/` được loại trừ
khỏi Git. Chạy kiểm tra `scripts/check-student-subs.ps1` trên từng tài
khoản trước khi triển khai để xác nhận Tenant, Region và quota SKU.

### Khởi tạo và kiểm tra

Chạy lần lượt cho `sub1-edge-lakehouse`, `sub2-kafka-ab`,
`sub3-kafka-c-spark-1` và `sub4-spark-23`, mỗi stack bằng tài khoản
Azure của Subscription tương ứng; cuối cùng chạy `network-peering`. Sao
chép `terraform.tfvars.example` thành `terraform.tfvars` và điền giá trị
thật trước khi `plan`.

``` powershell
az login

az account show --output table

cd infra\stacks\sub1-edge-lakehouse

terraform init

terraform fmt -check

terraform validate
```

Chọn Azure subscription dự định sử dụng trước khi thực hiện các thao tác
với hạ tầng.

``` powershell
az account set --subscription "<SUBSCRIPTION_ID>"
az account show --output table
```

### Xem xét các thay đổi hạ tầng

``` powershell
terraform plan
```

Để tạo một plan được lưu lại:

``` powershell
terraform plan -out=tfplan

terraform show tfplan
```

Chỉ apply sau khi đã xem xét các thay đổi được đề xuất:

``` powershell
terraform apply tfplan
```

Không bao giờ apply một plan khi chưa hiểu rõ việc tạo mới, cập nhật,
xóa hoặc thay thế tài nguyên.

### Quản lý IP động của máy khách

Script `scripts/update-my-ip.ps1` cập nhật quy tắc IP được phép trên
`vm-edge-nsg` (Sub 1) bằng địa chỉ IPv4 công khai hiện tại của bạn.

Chạy:

``` powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

.\scripts\update-my-ip.ps1 -SubscriptionId "<SUB1_ID>"
```

Script gọi `az network nsg rule update` trực tiếp và không chạy
Terraform. Hãy cập nhật `allowed_client_cidrs` trong `terraform.tfvars`
tương ứng để lần `terraform apply` sau không ghi đè quy tắc này.

### Các thành phần Terraform

| Đường dẫn | Trách nhiệm |
|---|---|
| `infra/modules/vnet` | VNet và subnet theo CIDR riêng của từng Subscription. |
| `infra/modules/vm-node` | VM, NIC, NSG, IP công khai (tùy chọn), Data Disk và Auto-Shutdown. |
| `infra/modules/adls-lakehouse` | Storage Account ADLS Gen2, filesystem và Lifecycle Policy. |
| `infra/stacks/sub1-edge-lakehouse` | `vm-edge`, `vm-loadgen` và ADLS Gen2. |
| `infra/stacks/sub2-kafka-ab` | `vm-kafka-1`, `vm-kafka-2` và 2 Data Disk. |
| `infra/stacks/sub3-kafka-c-spark-1` | `vm-kafka-3`, `vm-spark-1` và 1 Data Disk. |
| `infra/stacks/sub4-spark-23` | `vm-spark-2`, `vm-spark-3`. |
| `infra/stacks/network-peering` | VNet Peering full-mesh giữa 4 VNet. |
| `infra/legacy` | **Legacy:** Terraform của kiến trúc v1, gồm cả Azure IoT Hub (`iot-hub.tf`, `iot-hub-access.tf`). |

## 11. Các lưu ý về bảo mật

Dự án áp dụng các biện pháp bảo mật sau:

-   Xác thực SSH sử dụng public key.
-   Quyền truy cập SSH và các cổng NodePort được giới hạn bằng các quy
    tắc Network Security Group theo `allowed_client_cidrs`.
-   Chỉ `vm-edge` có Public IP; các VM Kafka và Spark chỉ có địa chỉ
    riêng, truy cập qua `vm-edge` làm SSH Jump Host.
-   Truy cập MQTT từ bên ngoài sử dụng TLS (cổng `8883`, NodePort
    `31884`).
-   Spark và Dashboard truy cập ADLS Gen2 bằng Service Principal (OAuth2)
    hoặc SAS Token lưu trong K8s Secret `adls-credentials`.
-   Storage Account yêu cầu TLS tối thiểu `TLS1_2` và lưu lượng truy cập
    Storage sử dụng HTTPS.
-   Terraform state, các tệp biến và plan đã lưu được loại trừ khỏi Git.
-   Không được commit private key, certificate, password hoặc các tệp
    môi trường production.

**Quan trọng:** Manifest EMQX trong repository không khai báo cấu hình
xác thực hay ACL cho MQTT. Cần cấu hình xác thực và quyền truy cập topic
trên EMQX (ví dụ qua EMQX Dashboard) và cung cấp thông tin đăng nhập qua
Secret `mqtt-bridge-credentials`; không đưa password hoặc certificate vào
repository.

Biến `shared_access_key_enabled` của Storage Account mặc định là `true`
để hỗ trợ phương án SAS; hãy đặt `false` nếu chỉ dùng OAuth.

Các file Terraform IoT Hub còn lại trong `infra/legacy` là legacy, không
thuộc kiến trúc hoạt động. Chúng vẫn khai báo local authentication và
public network access; hãy review riêng trước khi tạo hoặc áp dụng
Terraform plan. Điều này không xác nhận trạng thái của bất kỳ IoT Hub
resource nào trên Azure.

## 12. Quản lý chi phí

Các VM được thiết kế để chỉ bật khi làm việc. Dùng script để kiểm tra,
bật và tắt đồng loạt cả 8 VM trên 4 Subscription (sao chép
`scripts/cluster-nodes.example.json` thành `scripts/cluster-nodes.json`
và điền 4 Subscription ID thật; tệp này được `.gitignore`):

``` powershell
.\scripts\cluster-power.ps1 -Action status
.\scripts\cluster-power.ps1 -Action start
.\scripts\cluster-power.ps1 -Action stop
.\scripts\cluster-power.ps1 -Action start -IncludeLoadGen:$false
```

`-Action stop` gọi `az vm deallocate`. Không dùng `sudo shutdown` trên
VM vì cách này không dừng chi phí tính toán. Mỗi VM cũng có lịch
Auto-Shutdown hằng ngày lúc 23:00 (múi giờ `SE Asia Standard Time`) do
Terraform tạo.

Có thể deallocate từng máy ảo riêng lẻ khi nền tảng không được sử dụng.

Deallocate một VM:

``` powershell
az vm deallocate `
  --resource-group <RESOURCE_GROUP> `
  --name <VM_NAME>
```

Khởi động lại máy ảo khi cần:

``` powershell
az vm start `
  --resource-group <RESOURCE_GROUP> `
  --name <VM_NAME>
```

Deallocate VM sẽ dừng chi phí tính toán của máy ảo, nhưng disk, storage,
public IP và các tài nguyên liên quan khác vẫn có thể tiếp tục phát sinh
chi phí.

Các nguyên tắc giữ chi phí trong ngân sách Azure for Students:

-   Chỉ gắn một Public IP duy nhất trên `vm-edge`.
-   Không tạo Azure NAT Gateway, Azure VPN Gateway, Premium SSD hay Azure
    Databricks.
-   Lifecycle Policy của ADLS Gen2 tự xóa dữ liệu cũ sau 7 ngày.
-   Chỉ bật `vm-loadgen` khi chạy benchmark.

Bản dự toán trong `plan.md` ước tính khoảng 41 USD cho 35 giờ bật cụm
trong một tuần (khoảng 359/400 USD credit còn lại); đây là số ước tính,
không phải chi phí thực tế. Luôn kiểm tra thông tin chi phí và mức sử
dụng thực tế trên Azure.

## 13. Benchmark và kiểm thử chịu lỗi

Nhóm thực hiện 4 bài kiểm thử ở Mode A (MQTT) bằng
`scripts/run-benchmark.ps1` (hoặc `run-benchmark.sh`), mỗi mốc kéo dài
60 giây. Số liệu dưới đây được lấy từ
[docs/benchmark-report.md](docs/benchmark-report.md), kèm ảnh Dashboard,
Kafbat UI và Spark UI:

| Mốc | Target (msg/s) | Throughput thực tế | Spark Batch Duration | Freshness Lag | Lỗi xử lý |
|---|---:|---|---:|---:|---:|
| Baseline | 50 | ~50 msg/s | 7.43 s | 7.70 s | 3 |
| Medium Load | 5.000 | ~6.400 msg/s | 11.32 s | 11.54 s | 367 |
| High Load | 15.000 | Generator 15.100 msg/s; pipeline 12.455 rec/s | 23.97 s | 69.69 s | 1.456 |
| Kafka Failover | 15.000 | Quanh 15.000 (theo Dashboard) | Batch cuối 19.78 s, đỉnh khoảng 65 s | 159.10 s | - |

Ở mốc Failover, `vm-kafka-2` được tắt nóng khi đang bắn tải; Dashboard
ghi nhận chất lượng dữ liệu 99,49%.

Chạy benchmark từ `vm-loadgen` (các mốc `50`, `5k`, `15k`; script còn
hỗ trợ `25k`, `40k` và Mode B nhưng nhóm không đưa vào phạm vi báo cáo):

``` powershell
.\scripts\run-benchmark.ps1 -MqttHost <EDGE_PRIVATE_IP> -KafkaBootstrap <EDGE_PRIVATE_IP>:30094 -DurationSeconds 60
.\scripts\run-benchmark.ps1 -Tier 15k -DurationSeconds 180 -MqttHost <EDGE_PRIVATE_IP>
```

Script ghi log từng mốc kèm `summary.csv` và `summary.md`.

## 14. Phạm vi dự án và trạng thái triển khai

Repository hiện chứa:

-   Cấu hình hạ tầng Terraform theo module và 4 stack Subscription, cùng
    stack VNet Peering.
-   Bốn dịch vụ ứng dụng đang hoạt động cùng Dockerfile tương ứng.
-   Source code, Terraform và test files legacy của kiến trúc v1 (IoT
    Hub, Storage Consumer, Mosquitto); chúng không thuộc luồng dữ liệu,
    CI build matrix hoặc kiến trúc hiện tại.
-   Script bootstrap K3s và WireGuard dự phòng.
-   Kubernetes manifests cho namespace, StorageClass, Kafka (Strimzi),
    Kafbat UI, EMQX, MQTT Bridge, Spark (Master, Worker, Driver,
    maintenance CronJob) và Dashboard.
-   Cấu hình `docker-compose.local.yml` cho môi trường phát triển cục bộ.
-   Script vận hành và benchmark, báo cáo LaTeX trong `Report/`.
-   Các tệp ví dụ biến môi trường và các quy tắc loại trừ nhằm bảo vệ dữ
    liệu trong Git.

Kiến trúc hiện tại đặt Generator trên `vm-loadgen`; `vm-edge` chạy K3s
Server với EMQX, 3 bản sao MQTT-to-Kafka Bridge, Dashboard và Kafbat UI
trong namespace `iot-streaming`. Kafka 3 node KRaft (12 partitions,
`replication.factor=3`) chạy trên 3 VM `workload=kafka`; Spark Standalone
(1 Master, 3 Worker, 1 Driver) chạy trên 3 VM `workload=spark` và ghi
các bảng Delta Bronze / Silver / Gold vào filesystem `lakehouse` của ADLS
Gen2.

Hạn chế đã ghi nhận:

-   Ở mức tải khoảng 15.000 msg/s, Spark Batch Duration vượt chu kỳ xử
    lý 15 giây và Freshness Lag tăng (pipeline đạt 12.455 rec/s so với
    mục tiêu 15.000); mục tiêu 15.000 msg/s chưa được đáp ứng ổn định.
-   Báo cáo benchmark chưa ghi số liệu đối chiếu bản ghi mất hoặc trùng
    sau bài kiểm thử Kafka Failover.
-   Dự án không khẳng định exactly-once đầu-cuối (Producer `acks=1`, Spark
    đọc Kafka với `failOnDataLoss=false`).
-   Workflow CD chưa được cập nhật cho cụm K3s 7 node (xem mục 8).
-   Manifest EMQX chưa khai báo xác thực/ACL (xem mục 11).
-   Dashboard không phải thành phần HA; cụm K3s chỉ có một Server.

CI kiểm tra và build bốn service đang hoạt động; chỉ push lên `main`
mới publish image lên GHCR. CI có Terraform fmt/init/validate nhưng
không apply; Terraform apply là quy trình riêng. Các Secret runtime
(`adls-credentials`, `ghcr-credentials` và `mqtt-bridge-credentials`)
cần được cung cấp an toàn ngoài repository.

Tài liệu chi tiết:

- [Kiến trúc Spark và Lakehouse Medallion](docs/lakehouse-medallion.md)
- [Hạ tầng 4 Subscription, mạng và cụm K3s](docs/multi-sub-networking.md)
- [Báo cáo Benchmark](docs/benchmark-report.md)
- [Kế hoạch dự án](plan.md) và [Phân công công việc](phan_viec.md)
- Tài liệu của kiến trúc v1 (legacy):
  [Kiến trúc](docs/architecture.md),
  [Triển khai Kubernetes](docs/kubernetes-deployment.md),
  [CI/CD](docs/ci-cd.md),
  [Vận hành và khắc phục sự cố](docs/operations.md)


