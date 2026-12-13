# Kế Hoạch Nâng Cấp Hệ Thống: IoT Streaming Lakehouse (15k–40k+ msg/s)

> **Phạm vi tài liệu:** Bản kế hoạch thiết kế kiến trúc mục tiêu, tái cấu trúc thư mục, tối ưu chi phí **0 đồng tiền túi** trên **4 tài khoản Azure for Students** (tổng 400 USD credit miễn phí) và lộ trình triển khai chi tiết.

---

## 1. Mục tiêu & Ràng buộc dự án

### 1.1 Mục tiêu kỹ thuật
* **Nâng cấp throughput:** Từ ~50 msg/s (100 sensor × 0.5 Hz) lên **15,000–25,000 msg/s** end-to-end qua MQTT TLS và **30,000–50,000+ msg/s** ở chế độ stress-test Kafka → Spark.
* **Mở rộng phân tán thực thụ:**
  * **Kafka Cluster:** 3 node KRaft (3 broker kiêm controller, quorum chịu lỗi 1 node, 12 partitions, `replication.factor = 3`).
  * **Spark Cluster:** 3 node phân tán (Spark Standalone trên Kubernetes: 1 Master + 3 Workers trên 3 VM riêng biệt, chạy **Spark Structured Streaming**).
* **Nâng cấp Data Lake lên Lakehouse chuẩn Medallion:** Thay thế mô hình `Storage Consumer -> Blob JSONL (Cool) -> Spark polling tải /tmp` bằng **Azure Data Lake Storage Gen2 (Hot, HNS=true) + Delta Lake mã nguồn mở** gồm 3 tầng **Bronze / Silver / Gold** (có ACID Transaction, Exactly-Once, Quarantine dữ liệu lỗi, Time Travel và Auto-Compaction).

### 1.2 Ràng buộc hạ tầng & Chọn Region tối ưu
Nhóm có **4 tài khoản Azure for Students** (mỗi tài khoản 100 USD credit/12 tháng, giới hạn phổ biến **≤ 4 vCPU/region**, không cần thẻ tín dụng) với 5 region được phép: `["uaenorth", "indonesiacentral", "eastasia", "japaneast", "malaysiawest"]`.

| Region | Giá `Standard_D2as_v5` (2 vCPU, 8 GB) | Giá `Standard_B2as_v2` (2 vCPU, 8 GB) | Đánh giá cho nhóm tại Việt Nam |
|---|---:|---:|---|
| **`malaysiawest`** *(Ưu tiên #1)* | **~0.0972 USD/giờ** | **~0.0855 USD/giờ** | Rẻ nhất (rẻ hơn `eastasia` ~18%), ping thấp nhất từ Việt Nam (~25–35 ms). |
| **`indonesiacentral`** *(Dự phòng #1)* | ~0.0972 USD/giờ | ~0.0855 USD/giờ | Giá tương đương Malaysia, gần Việt Nam. |
| **`eastasia`** *(Dự phòng #2 — ổn định)* | ~0.1190 USD/giờ | ~0.1050 USD/giờ | Đắt hơn ~18% nhưng hạ tầng trưởng thành, đã chứng minh chạy sẵn trong repo cũ. |
| `japaneast` | ~0.1120 USD/giờ | ~0.0980 USD/giờ | Ping xa hơn khu vực Đông Nam Á. |
| `uaenorth` | Cao hơn | Cao hơn | Xa Việt Nam, độ trễ lớn. |

**Quyết định Region & SKU (đã kiểm tra thực tế trên cả 4 tài khoản):**
* **Region chốt cứng:** **`eastasia`** — là region duy nhất gần Việt Nam xuất hiện đồng thời ở cả 4 tài khoản (Tuyền thiếu `malaysiawest`, Hoàng thiếu `indonesiacentral`), đồng thời hỗ trợ sẵn Auto-Shutdown 23:00 (`Microsoft.DevTestLab/schedules`).
* **SKU VM chốt cứng:** **`Standard_B2as_v2`** (2 vCPU, 8 GB RAM — ~0.105 USD/giờ tại `eastasia`), do `Standard_D2as_v5` bị quota `0` trên Azure for Students.
* **Cấu trúc Tenant:** Sub 2 (Hoàng), Sub 3 (Hải), Sub 4 (Tuyền) cùng Tenant trường HCMUT (VNet Peering nội bộ trực tiếp); Sub 1 (Lân) ở Tenant cá nhân (nối qua Cross-Tenant Peering hoặc WireGuard dự phòng).

---

## 2. Đề xuất cấu trúc thư mục mới

Hiện tại thư mục gốc đang chứa lẫn hơn 15 file `.tf`, các script test legacy (`test_iothub_*.py`), key `.pub`, và `services/` vẫn lẫn `iot-hub-bridge/` cũ. Khi chuyển sang **4 subscription Terraform** + **1 cụm K3s đa node** + **Local Dev**, nên tổ chức lại như sau để **4 thành viên làm việc song song ít xung đột Git**:

```text
azure-iot-streaming-infrastructure/
├── plan.md                              # Kế hoạch kiến trúc & triển khai tổng thể
├── phan_viec.md                         # Phân công chi tiết cho 4 thành viên
├── README.md                            # Tài liệu tổng quan dự án (cập nhật cuối cùng)
├── .env.example                         # Mẫu biến môi trường (local & cloud)
├── docker-compose.local.yml             # Môi trường Dev local 0đ (EMQX + Kafka + Spark + Delta + Dashboard)
│
├── infra/                               # Toàn bộ Terraform IaC (tách gọn khỏi thư mục root)
│   ├── modules/
│   │   ├── vnet/                        # Module VNet + Subnet theo CIDR riêng từng Sub
│   │   ├── vm-node/                     # Module VM + NIC + NSG + OS/Data Disk + Auto-Shutdown 23:00
│   │   └── adls-lakehouse/              # Module ADLS Gen2 (HNS=true, Hot, Lifecycle xóa sau 7 ngày)
│   ├── stacks/
│   │   ├── sub1-edge-lakehouse/         # Sub 1: vm-edge (1 Public IP) + vm-loadgen + ADLS Gen2
│   │   ├── sub2-kafka-ab/               # Sub 2: vm-kafka-1 + vm-kafka-2 (+ 2 Data Disk E6 64GB)
│   │   ├── sub3-kafka-c-spark-1/        # Sub 3: vm-kafka-3 (+ Data Disk E6) + vm-spark-1
│   │   ├── sub4-spark-23/               # Sub 4: vm-spark-2 + vm-spark-3
│   │   └── network-peering/             # VNet Peering Full-Mesh (6 cặp) cho 4 Sub
│   └── legacy/                          # Lưu các file .tf cũ (compute.tf, iot-hub.tf...) để đối chiếu
│
├── deployments/
│   ├── k3s/                             # Bootstrap 1 cụm K3s Multi-Node duy nhất
│   │   ├── install-server.sh            # Cài K3s Server trên vm-edge
│   │   ├── install-agent.sh             # Join K3s Agent + gắn Label/Taint + mount Kafka disk
│   │   └── wireguard-fallback/          # Template WireGuard mesh dự phòng nếu Tenant khóa Peering
│   └── kubernetes/
│       ├── base/
│       │   ├── namespace.yaml           # Namespace iot-streaming
│       │   └── secrets-template.yaml    # Mẫu K8s Secret (ADLS OAuth/SAS, EMQX auth, GHCR)
│       ├── emqx/                        # EMQX MQTT Broker (thay Mosquitto cho 15k-25k msg/s)
│       ├── mqtt-bridge/                 # Deployment 3 replicas (MQTT v5 Shared Sub + LZ4)
│       ├── kafka/                       # Strimzi Operator + KafkaNodePool 3 node KRaft + Topic + Kafbat UI
│       ├── spark/                       # Spark Master + 3 Spark Workers + Driver + CronJob OPTIMIZE/VACUUM
│       ├── dashboard/                   # Streamlit Dashboard (delta-rs đọc Gold Layer)
│       └── legacy-mosquitto/            # Lưu cấu hình Mosquitto cũ làm fallback/so sánh
│
├── services/
│   ├── generator/                       # Load Generator đa tiến trình (Mode MQTT + Mode Kafka Direct)
│   ├── mqtt-bridge/                     # Bridge tối ưu (bỏ log/parse thừa, Shared Sub, LZ4 batching)
│   ├── spark-processor/                 # Structured Streaming + Delta Lake Medallion + maintenance.py
│   ├── dashboard/                       # Streamlit + delta-rs (KPI Throughput/Lag + Top-30 + Time Travel)
│   └── legacy/                          # Chuyển iot-hub-bridge/ và storage-consumer/ vào đây để tham chiếu
│
├── scripts/                             # Script vận hành & kiểm soát chi phí
│   ├── check-student-subs.ps1           # Kiểm tra Tenant, Allowed Regions, Quota vCPU trên 4 Sub
│   ├── cluster-power.ps1                # Bật/tắt (start/deallocate) đồng loạt 8 VM trên 4 Sub
│   ├── run-benchmark.ps1                # Kịch bản benchmark bậc thang 50 -> 5k -> 15k -> 25k -> 40k msg/s
│   └── update-my-ip.ps1                 # Cập nhật IP nhóm trên NSG của vm-edge
│
├── docs/                                # Tài liệu kỹ thuật & báo cáo nghiệm thu
│   ├── architecture.md
│   ├── lakehouse-medallion.md           # Thiết kế Bronze/Silver/Gold + Schema + Delta Lake
│   ├── multi-sub-networking.md          # Hướng dẫn VNet Peering / WireGuard trên 4 Sub
│   ├── benchmark-report.md              # Bảng số liệu đối chiếu & kết quả test Fault-Tolerance
│   ├── operations.md
│   └── ci-cd.md
│
└── .github/
    └── workflows/
        ├── ci.yml                       # Build & push 4 Docker images lên GHCR
        └── cd.yml                       # Deploy vào cụm K3s thống nhất qua vm-edge
```

---

## 3. Kiến trúc hạ tầng 4 Subscription (≤ 4 vCPU / Tài khoản)

```mermaid
flowchart TB
    subgraph SUB1["Sub 1 · VNet 10.10.0.0/16 (≤ 4 vCPU)"]
        EDGE["vm-edge · D2as_v5 (2vCPU/8GB)<br/>1 Public IP duy nhất<br/>K3s Server · EMQX · Bridge · Dashboard · Kafbat UI"]
        LGEN["vm-loadgen · B2as_v2 (2vCPU/8GB)<br/>Chỉ bật khi benchmark<br/>Multi-process MQTT / Kafka Stress"]
        ADLS[("ADLS Gen2 · Hot · HNS=true<br/>Delta Lakehouse: Bronze / Silver / Gold")]
    end

    subgraph SUB2["Sub 2 · VNet 10.20.0.0/16 (4 vCPU)"]
        K1["vm-kafka-1 · D2as_v5 (2vCPU/8GB)<br/>+ 64GB SSD E6 · kafka-0"]
        K2["vm-kafka-2 · D2as_v5 (2vCPU/8GB)<br/>+ 64GB SSD E6 · kafka-1"]
    end

    subgraph SUB3["Sub 3 · VNet 10.30.0.0/16 (4 vCPU)"]
        K3["vm-kafka-3 · D2as_v5 (2vCPU/8GB)<br/>+ 64GB SSD E6 · kafka-2"]
        S1["vm-spark-1 · D2as_v5 (2vCPU/8GB)<br/>Spark Master + Spark Worker 1"]
    end

    subgraph SUB4["Sub 4 · VNet 10.40.0.0/16 (4 vCPU)"]
        S2["vm-spark-2 · D2as_v5 (2vCPU/8GB)<br/>Spark Worker 2"]
        S3["vm-spark-3 · D2as_v5 (2vCPU/8GB)<br/>Spark Worker 3"]
    end

    SUB1 <-->|"VNet Peering Full-Mesh (6 cặp)<br/>hoặc WireGuard Mesh (0 USD)"| SUB2
    SUB1 <--> SUB3
    SUB1 <--> SUB4
    SUB2 <--> SUB3
    SUB2 <--> SUB4
    SUB3 <--> SUB4
```

### Quy hoạch tài nguyên & Mạng
* **Tổng năng lực cụm:** 8 VM (7 VM cụm K3s + 1 VM LoadGen) = **16 vCPU, 64 GB RAM**; **không tài khoản nào vượt quá 4 vCPU**.
* **Chỉ gắn 1 Public IP duy nhất** trên `vm-edge` (làm SSH Jump Host, cổng MQTT TLS `31884`, Dashboard `32006`; truy cập Spark UI / Kafbat UI qua SSH Port Forwarding để vừa bảo mật vừa tiết kiệm ~22 USD/tháng).
* **Dải IP không xung đột:**
  * VM Subnets: `10.10.1.0/24` (Sub 1), `10.20.1.0/24` (Sub 2), `10.30.1.0/24` (Sub 3), `10.40.1.0/24` (Sub 4).
  * K3s Pod CIDR: `10.244.0.0/16` | K3s Service CIDR: `10.245.0.0/16`.
* **Nối mạng liên Subscription:**
  * *Ưu tiên:* **Azure VNet Peering Full-Mesh (6 cặp)** — độ trễ < 2 ms, không tốn tiền Gateway, chỉ tính ~0.01 USD/GB lưu lượng nội vùng.
  * *Dự phòng (nếu Tenant trường khóa Cross-Tenant Peering):* **WireGuard Mesh trực tiếp** (dải `10.99.0.0/24`, UDP `51820`) hoặc **Tailscale Free Plan** — chi phí 0 USD. **Tuyệt đối không tạo Azure VPN Gateway hay Azure NAT Gateway.**
* **Xác thực ADLS Gen2 xuyên Subscription:** Tạo 1 **Service Principal (OAuth2)** ở Sub 1 (gán role `Storage Blob Data Contributor`) hoặc dùng **SAS Token** (nếu Tenant khóa App Registration), lưu vào 1 Kubernetes Secret dùng chung cho Spark Workers (ở Sub 3, 4) và Dashboard (ở Sub 1).

---

## 4. Kiến trúc Luồng Dữ Liệu & Lakehouse Medallion

```mermaid
flowchart LR
    GEN["Load Generator<br/>15k-40k msg/s"] -->|"MQTT / hoặc thẳng Kafka"| EMQX["EMQX Broker<br/>Đa luồng · Shared Sub"]
    EMQX --> BRIDGE["MQTT Bridge (3 pods)<br/>Raw bytes · LZ4 · No per-msg log"]
    BRIDGE --> KAFKA[("Kafka 3-Node KRaft<br/>12 Partitions · RF=3 · LZ4")]
    KAFKA -->|"Direct Structured Streaming<br/>3 Spark Executors song song"| BATCH["Spark foreachBatch (10s)<br/>maxOffsetsPerTrigger=300k"]

    BATCH --> BRONZE[("Bronze Delta<br/>iot_raw")]
    BATCH --> CLEAN[("Silver Delta<br/>iot_cleaned")]
    BATCH --> ANOM[("Silver Delta<br/>iot_anomalies")]
    BATCH --> QUAR[("Silver Delta<br/>iot_quarantine")]
    CLEAN --> GOLD[("Gold Delta<br/>device_metrics_1m<br/>device_latest_state (MERGE)<br/>pipeline_kpi")]
    GOLD -->|"delta-rs (~100ms)"| DASH["Streamlit Dashboard<br/>KPI + Top-30 + Time Travel"]
```

### Thiết kế chi tiết từng tầng
1. **Load Generator (`services/generator/`):**
   * Chạy trên `vm-loadgen` trong Azure VNet, hỗ trợ 2 chế độ:
     * *Mode A (MQTT Full E2E):* `multiprocessing` + `orjson` + `paho-mqtt` (`max_inflight_messages_set(0)`) hoặc `emqtt-bench` bắn **15,000–25,000 msg/s** (1,000 sensors × 15–25 Hz, giữ 4% bản ghi bất thường + chèn tỷ lệ nhỏ bản ghi lỗi để test Quarantine).
     * *Mode B (Direct Kafka Stress-Test):* `confluent-kafka` đa tiến trình bắn **30,000–50,000 msg/s** thẳng vào Kafka.
2. **EMQX & MQTT-Kafka Bridge (`services/mqtt-bridge/`):**
   * Thay Mosquitto bằng **EMQX 5.8** (1 pod trên `vm-edge`, 1 vCPU / 1.5 GiB RAM, tắt persistence).
   * Bridge scale **3 replicas** subscribe `$share/iot-bridge/iot/sensors/data`, bỏ `print()` từng message (in summary 5s/lần), bỏ `json.loads`/`json.dumps` thừa, cấu hình Producer `linger.ms=20`, `batch.size=131072`, `compression.type=lz4`, `acks=1`, `queue.buffering.max.messages=500000`.
3. **Kafka 3-Node KRaft (`deployments/kubernetes/kafka/`):**
   * Cài bằng **Strimzi Kafka Operator** (`Kafka` + `KafkaNodePool`, 3 replicas `broker,controller`, `podAntiAffinity` + `nodeSelector: workload=kafka`).
   * Mỗi broker trên 1 VM `D2as_v5`: Heap `-Xms2g -Xmx2g` (dành ~3.5 GB RAM cho Linux Page Cache), PVC 60 GiB gắn vào Data Disk SSD E6 64 GB (`xfs`, `noatime`).
   * Topic `iot-sensor-data`: **12 partitions**, `replication.factor=3`, `min.insync.replicas=2`, `compression.type=lz4`, `retention.ms=7200000` (2h), `retention.bytes=10737418240` (10 GB/partition).
   * Triển khai **Kafbat UI** trên `vm-edge` để theo dõi broker, partition, lag và throughput.
4. **Spark 3-Node Standalone (`deployments/kubernetes/spark/` & `services/spark-processor/`):**
   * `spark-master` (trên `vm-spark-1`: 0.5 CPU / 1 GiB RAM, UI `:8080`).
   * 3 `spark-worker` (1 pod/VM trên `vm-spark-1..3`, mỗi worker `2 cores / 5g RAM`, `podAntiAffinity` + `nodeSelector: workload=spark`).
   * `spark-driver` (Headless Service + `spark.driver.host=<POD_IP>`), cấu hình `spark.executor.instances=3`, `spark.executor.cores=2`, `spark.executor.memory=4g`, **`spark.sql.shuffle.partitions=12`** (giảm mạnh độ trễ micro-batch so với mặc định 200).
   * Đóng gói sẵn JAR (`spark-sql-kafka-0-10_2.12:3.5.5`, `delta-spark_2.12:3.2.1`, `hadoop-azure:3.3.4`) trong Docker image dùng chung cho Master/Worker/Driver.
5. **Lakehouse Medallion trên ADLS Gen2 (`storage` + `spark_processor.py`):**
   * Storage Account mới: `is_hns_enabled = true`, `access_tier = "Hot"`, tắt Blob Versioning (Delta log quản lý version), bật **Lifecycle Policy xóa file cũ sau 7 ngày**.
   * Trong `foreachBatch` (chu kỳ 10s, `maxOffsetsPerTrigger=300000`), đọc Kafka **1 lần** → cache trong RAM Executor → ghi đồng thời:
     * **Bronze (`bronze/iot_raw`):** raw payload + metadata Kafka (`partition`, `offset`, `kafka_timestamp`, `ingest_date`), nén Parquet+Zstd.
     * **Silver (`silver/iot_cleaned`, `silver/iot_anomalies`, `silver/iot_quarantine`):** parse bằng schema cứng `from_json`, tách bản ghi lỗi sang Quarantine, lọc anomaly song song bằng Spark DataFrame.
     * **Gold (`gold/device_metrics_1m`, `gold/device_latest_state`, `gold/pipeline_kpi`):** tổng hợp cửa sổ 1 phút, dùng **Delta `MERGE INTO` (ACID Upsert)** thay `spark_state.json`, ghi KPI throughput/latency/quality mỗi batch.
   * K8s CronJob (`maintenance.py`) chạy định kỳ 30–60 phút thực hiện `OPTIMIZE ... ZORDER BY (device_id)` và `VACUUM RETAIN 24 HOURS`.
6. **Dashboard (`services/dashboard/`):**
   * Đọc thẳng các bảng Gold Delta trên ADLS Gen2 bằng **`deltalake` (`delta-rs`)** (không cần Spark, tốc độ ~100 ms).
   * Giữ các chỉ số nghiệp vụ cũ + bổ sung biểu đồ **Throughput & Batch Duration theo thời gian**, giới hạn bảng/biểu đồ **Top-30 thiết bị**, và tab **Delta Time Travel** (chọn version lịch sử của bảng Gold).

---

## 5. Dự toán chi phí (4 tài khoản Azure for Students — 0 VNĐ tiền túi)

Đơn giá tính theo vùng đã chốt **`eastasia`** với SKU **`Standard_B2as_v2`** (~0.105 USD/giờ).

### Kịch bản chạy gấp trong 4–7 ngày (~35 giờ bật cụm thực tế)

| Subscription | Tài nguyên triển khai | Compute (35h) | Disk (1 tuần) | IP + ADLS + Peering | **Tổng (1 tuần)** | **Credit dư / 100 USD** |
|---|---|---:|---:|---:|---:|---:|
| **Sub 1** | `vm-edge` (`B2as_v2`, 35h) + `vm-loadgen` (`B2as_v2`, 15h) + ADLS Gen2 | 3.68 + 1.58 = **5.26 USD** | 2 × E4 ≈ **1.20 USD** | 1 IP (0.85) + ADLS (1.50) + Peering (1.00) = **3.35 USD** | **~9.81 USD** | **~90.19 USD** |
| **Sub 2** | `vm-kafka-1` + `vm-kafka-2` (`2 × B2as_v2`, 35h) | **7.35 USD** | 2 × E4 + 2 × E6 ≈ **3.60 USD** | Peering **0.80 USD** | **~11.75 USD** | **~88.25 USD** |
| **Sub 3** | `vm-kafka-3` + `vm-spark-1` (`2 × B2as_v2`, 35h) | **7.35 USD** | 2 × E4 + 1 × E6 ≈ **2.40 USD** | Peering **0.80 USD** | **~10.55 USD** | **~89.45 USD** |
| **Sub 4** | `vm-spark-2` + `vm-spark-3` (`2 × B2as_v2`, 35h) | **7.35 USD** | 2 × E4 ≈ **1.20 USD** | Peering **0.50 USD** | **~9.05 USD** | **~90.95 USD** |
| **TỔNG CẢ NHÓM** | **8 VM · 16 vCPU · 64 GB RAM** | **27.31 USD** | **8.40 USD** | **5.45 USD** | **~41.16 USD** | **Dư ~359 / 400 USD** |

* Nếu sau 1 tuần cần giữ cụm thêm để chờ ngày bảo vệ (chỉ bật khi diễn tập, còn lại `deallocate`), chi phí phát sinh thêm chỉ khoảng **10–15 USD/tuần** → **0 VNĐ tiền túi**.
* **5 quy tắc bắt buộc bảo toàn 0 VNĐ:**
  1. Cài **Auto-Shutdown 23:00 hàng ngày** bằng Terraform cho toàn bộ 8 VM.
  2. Luôn tắt máy bằng `scripts/cluster-power.ps1 -Action stop` (`az vm deallocate`), **không** dùng `sudo shutdown`.
  3. Chỉ gắn **1 Static Public IP duy nhất** trên `vm-edge`.
  4. Không tạo Azure NAT Gateway, Azure VPN Gateway, Premium SSD hay Azure Databricks.
  5. Tách Terraform state của ADLS Gen2 riêng để có thể `terraform destroy` các VM sau khi xong demo mà vẫn giữ nguyên dữ liệu Lakehouse.

---

## 6. Lộ trình triển khai gấp (4 ngày cốt lõi + 1–3 ngày dự phòng)

Để chắc chắn hoàn thành trong **4 ngày** (tối đa **1 tuần**), áp dụng nguyên tắc **làm song song ngay từ Ngày 1**, **cắt bỏ các việc không chặn đường găng** (như tự động hóa `cd.yml` chuyển sang ngày dự phòng, dùng `kubectl apply` trực tiếp trong 4 ngày chính), và đặt **timebox 30 phút** cho VNet Peering (nếu bị Tenant chặn thì chuyển ngay sang WireGuard/Tailscale).

| Ngày | Mục tiêu chính | Đầu việc song song | Tiêu chí hoàn thành cuối ngày |
|---|---|---|---|
| **Ngày 1** | Chốt hạ tầng, dựng VM & code lõi local | • **Sáng (1–2h):** Chạy `check-student-subs.ps1` trên 4 Sub chốt Region (`malaysiawest` / `eastasia`), chốt Schema 3 bảng Gold.<br>• **Chiều–Tối:** Dựng Terraform 4 Sub + ADLS Gen2 + nối mạng liên Sub; đồng thời dựng `docker-compose.local.yml` và viết xong code Bridge tối ưu, Generator đa tiến trình, Spark Medallion, Dashboard `delta-rs`. | 8 VM đã chạy & thông mạng; ADLS Gen2 sẵn sàng; code các service chạy được trên local |
| **Ngày 2** | Dựng K3s 7 node & Deploy toàn bộ Stack | • **Sáng:** Cài K3s Server (`vm-edge`), join 6 Agent (Labels/Taints/Disk 64 GB), tạo K8s Secret ADLS Gen2, xong `cluster-power.ps1`.<br>• **Chiều–Tối:** Build/push 4 Docker images lên GHCR; deploy EMQX + 3 Bridge + Strimzi Kafka 3 node + Kafbat UI + Spark Master/3 Workers/Driver + Dashboard lên K3s. | `kubectl get nodes` đủ 7 node `Ready`; toàn bộ pod chạy `Running` trên cụm Azure |
| **Ngày 3** | Tích hợp E2E & Tối ưu tải 15k–40k msg/s | • **Sáng:** Chạy thông suốt luồng `Generator (vm-loadgen) -> EMQX -> 3 Bridge -> 3 Kafka -> 3 Spark -> ADLS Gen2 Delta -> Dashboard`.<br>• **Chiều–Tối:** Tuning hiệu năng (`shuffle.partitions=12`, `linger.ms`, `maxOffsetsPerTrigger`, RAM worker), chạy thử bậc thang 5k → 15k → 25k → 40k msg/s và xử lý mọi lỗi OOM/lag. | Pipeline xử lý ổn định ≥ 15k–25k msg/s (MQTT) và ≥ 30k–40k msg/s (Kafka Direct); batch Spark < 10s; dữ liệu đủ 3 tầng Bronze/Silver/Gold + Quarantine |
| **Ngày 4** | Benchmark chính thức, Test Failover & Chốt báo cáo | • **Sáng:** Chạy benchmark ghi số liệu chuẩn; test tắt nóng 1 node Kafka (`vm-kafka-2`) & kill 1 Spark Worker; chạy CronJob `OPTIMIZE/VACUUM` và kiểm chứng Delta Time Travel trên Dashboard.<br>• **Chiều:** Hoàn thiện `docs/benchmark-report.md`, cập nhật `README.md`, chụp đủ bằng chứng và chạy `cluster-power.ps1 -Action stop`. | Có đầy đủ bảng số liệu, ảnh chụp (Dashboard, Spark UI, Kafbat UI, ADLS Gen2) và tài liệu sẵn sàng nộp |
| **Ngày 5–7** *(Dự phòng)* | Xử lý phát sinh & Hoàn thiện phụ trợ | • Dự phòng xử lý lỗi mạng/hiệu năng nếu Ngày 3–4 kéo dài.<br>• Cập nhật `.github/workflows/cd.yml` (nếu cần), dọn dẹp repo và diễn tập demo bảo vệ. | Hệ thống sẵn sàng bật lại nhanh trong 5 phút bằng `cluster-power.ps1` cho buổi bảo vệ |
