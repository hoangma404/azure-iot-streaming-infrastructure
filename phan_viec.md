# Phân Công Công Việc Chi Tiết (Nhóm 4 Thành Viên — Tiến Độ 4–7 Ngày)

> **Nguyên tắc phối hợp:**
> * Mỗi thành viên phụ trách **1 tài khoản Azure for Students** (≤ 4 vCPU/tài khoản, 0 VNĐ tiền túi) và **1 vùng thư mục độc lập** để làm song song ngay từ Ngày 1, tránh xung đột Git.
> * **Tiến độ mục tiêu:** Hoàn thành toàn bộ hệ thống & benchmark trong **4 ngày** (Ngày 5–7 làm đệm xử lý phát sinh và diễn tập bảo vệ).

---

## 1. Tổng quan phân bổ mảng phụ trách

| Thành viên | Tài khoản Azure phụ trách | Cụm / Mảng phụ trách chính | Thư mục sở hữu chính trong repo |
|---|---|---|---|
| **Lân** | **Sub 1** (`vm-edge`, `vm-loadgen`, ADLS Gen2) | Hạ tầng Terraform Multi-Sub, Mạng liên Sub (VNet Peering / WireGuard), Cụm K3s 7 node & Script bật/tắt | `infra/`, `deployments/k3s/`, `scripts/check-student-subs.ps1`, `scripts/cluster-power.ps1`, `.github/workflows/cd.yml` |
| **Hoàng** | **Sub 2** (`vm-kafka-1`, `vm-kafka-2`) | Tầng Ingest tốc độ cao (Load Generator, EMQX, MQTT-Kafka Bridge tối ưu) & Cụm Kafka 3 node KRaft (Strimzi + Kafbat UI) | `services/generator/`, `services/mqtt-bridge/`, `deployments/kubernetes/emqx/`, `deployments/kubernetes/mqtt-bridge/`, `deployments/kubernetes/kafka/` |
| **Hải** | **Sub 3** (`vm-kafka-3`, `vm-spark-1`) | Môi trường Dev Local (`docker-compose.local.yml`), Cụm Spark 3 node phân tán & Lakehouse Medallion Delta Lake | `docker-compose.local.yml`, `services/spark-processor/`, `deployments/kubernetes/spark/`, `docs/lakehouse-medallion.md` |
| **Tuyền** | **Sub 4** (`vm-spark-2`, `vm-spark-3`) | Nâng cấp Dashboard Streamlit (`delta-rs`), Tổng hợp kết quả Benchmark & Tài liệu dự án (`README.md`, báo cáo nghiệm thu) | `services/dashboard/`, `deployments/kubernetes/dashboard/`, `docs/benchmark-report.md`, `README.md` |

---

## 2. Chi tiết đầu việc từng thành viên (theo từng ngày)

### 👤 1. Lân — Hạ tầng Cloud, Mạng Multi-Subscription & Cụm K3s

**Ngày 1 — Kiểm tra 4 Sub, Tái cấu trúc & Dựng 8 VM + ADLS Gen2:**
* Viết `scripts/check-student-subs.ps1` để cả 4 bạn chạy kiểm tra Tenant ID, Policy Allowed Regions và SKU Quota (đã chốt cứng Region **`eastasia`**, SKU **`Standard_B2as_v2`**; Sub 2/3/4 cùng Tenant HCMUT, Sub 1 khác Tenant).
* Tái cấu trúc cây thư mục repo theo `plan.md` (chuyển các file `.tf` cũ vào `infra/legacy/`, chuyển `iot-hub-bridge` và `storage-consumer` vào `services/legacy/`).
* Viết Terraform gọn nhẹ (`infra/modules/vnet`, `vm-node`, `adls-lakehouse` và 4 stacks `sub1..sub4`):
  * 8 VM với **Auto-Shutdown 23:00 hàng ngày**, chỉ gắn 1 Public IP duy nhất trên `vm-edge`, gắn 3 Data Disk E6 (64 GB) cho 3 VM Kafka.
  * Tạo ADLS Gen2 (`is_hns_enabled = true`, `access_tier = "Hot"`, tắt Blob Versioning, Lifecycle xóa sau 7 ngày) + tạo Service Principal / SAS Secret.
* Nối mạng liên Sub (`infra/stacks/network-peering/`): thử VNet Peering Full-Mesh (6 cặp); **nếu bị Tenant chặn quá 30 phút thì chuyển ngay sang WireGuard Mesh** (`deployments/k3s/wireguard-fallback/`) để không chậm tiến độ.

**Ngày 2 — Dựng cụm K3s 7 node & Script vận hành:**
* Chạy `deployments/k3s/install-server.sh` (`vm-edge`) và `install-agent.sh` (6 VM worker), gắn Label/Taint (`workload=kafka`, `workload=spark`) và format/mount Data Disk 64 GB vào `/mnt/kafka-data`.
* Tạo `deployments/kubernetes/base/namespace.yaml` và K8s Secret chứa credentials ADLS Gen2 + GHCR.
* Viết `scripts/cluster-power.ps1` (`start` / `deallocate` đồng bộ 8 VM trên 4 Sub) và cập nhật `scripts/update-my-ip.ps1`.

**Ngày 3–4 — Hỗ trợ tích hợp, Theo dõi tài nguyên & Dự phòng (Ngày 5–7):**
* Phối hợp kiểm tra mạng/CPU/RAM khi chạy tải đến 15k msg/s, đảm bảo cả nhóm tắt cụm đúng cách mỗi tối.
* Viết `docs/multi-sub-networking.md` và cập nhật `.github/workflows/cd.yml` (trong Ngày 5–7 nếu còn thời gian).

**Tiêu chí bàn giao:**
* `kubectl get nodes --show-labels` hiện đủ 7 node `Ready` trên 4 Sub; ping nội bộ < 5 ms; ADLS Gen2 đọc/ghi được qua K8s Secret.
* `cluster-power.ps1 -Action stop` đưa cả 8 VM về `VM deallocated`.

---

### 👤 2. Hoàng — Ingestion tốc độ cao, Cụm Kafka 3 Node & Load Testing

**Ngày 1 — Viết lại Bridge & Load Generator (test local):**
* Viết lại `services/mqtt-bridge/mqtt_to_kafka.py`:
  * Xóa `print()` từng message → in thống kê 5 giây/lần (`msg/s`, `errors`).
  * Bỏ `json.loads()` / `json.dumps()` thừa → đẩy thẳng raw bytes `msg.payload`.
  * Dùng **MQTT v5 Shared Subscription** (`$share/iot-bridge/iot/sensors/data`).
  * Cấu hình `confluent_kafka.Producer`: `linger.ms=20`, `batch.size=131072`, `compression.type=lz4`, `acks=1`, `queue.buffering.max.messages=500000`.
* Nâng cấp `services/generator/data_generator.py` chạy đa tiến trình (`multiprocessing` + `orjson`) với 2 chế độ:
  * **Mode A (MQTT):** bắn tối đa 15,000 msg/s (1,000 sensors, 4% anomaly + ~0.5% bản ghi lỗi để test Quarantine).
  * **Mode B (Kafka Direct):** Generator có hỗ trợ chế độ bắn thẳng vào Kafka, nhưng chế độ này **không nằm trong phạm vi benchmark** của nhóm.
* Test thông luồng trên `docker-compose.local.yml`.

**Ngày 2 — Deploy EMQX, 3 Bridge & Kafka 3 node KRaft trên K3s:**
* Deploy **EMQX 5.8** (`deployments/kubernetes/emqx/`, 1 pod trên `vm-edge`, tắt persistence, port `1883` nội bộ + `8883` TLS NodePort `31884`).
* Build/push image `mqtt-bridge` lên GHCR và deploy **3 replicas** (`deployments/kubernetes/mqtt-bridge/`).
* Cài **Strimzi Kafka Operator** và triển khai cụm **Kafka 3 node KRaft** (`deployments/kubernetes/kafka/`): 3 replicas `broker,controller`, `podAntiAffinity` + `nodeSelector: workload=kafka`, Heap `-Xms2g -Xmx2g`, PVC 60 GiB trên Data Disk E6.
* Tạo `KafkaTopic` `iot-sensor-data` (**12 partitions**, `replication.factor=3`, `min.insync.replicas=2`, `compression.type=lz4`, `retention.ms=7200000`, `retention.bytes=10737418240`) + deploy **Kafbat UI** trên `vm-edge`.

**Ngày 3–4 — Stress-Test & Kafka Fault-Tolerance:**
* Chạy `scripts/run-benchmark.ps1` từ `vm-loadgen` theo 3 mốc 50 → 5k → 15k msg/s, phối hợp với Hải tinh chỉnh batching/lag.
* Thực hiện bài test tắt nóng `vm-kafka-2` khi đang bắn 15,000 msg/s, lưu bằng chứng Kafbat UI chứng minh bầu lại Leader tự động và 0 mất gói.

**Tiêu chí bàn giao:**
* EMQX + 3 Bridge tiếp nhận được mức tải 15k msg/s (Mode A).
* Cụm Kafka 3 broker chạy trên 3 VM riêng (Sub 2 + Sub 3), vượt qua bài test failover.

---

### 👤 3. Hải — Cụm Spark 3 Node & Lakehouse Medallion Delta Lake

**Ngày 1 — Local Dev, Docker Image Spark & Viết Pipeline Medallion:**
* Tạo `docker-compose.local.yml` tối giản (EMQX + Kafka 1 node + Spark local + Delta local) ngay đầu ngày để Hoàng và Tuyền dùng test song song; **chốt hợp đồng Schema 3 bảng Gold** gửi Tuyền trong buổi sáng Ngày 1.
* Nâng cấp `services/spark-processor/Dockerfile` đóng gói sẵn JAR (`spark-sql-kafka-0-10_2.12:3.5.5`, `delta-spark_2.12:3.2.1`, `hadoop-azure:3.3.4`) dùng chung cho Master/Worker/Driver.
* Viết lại `services/spark-processor/spark_processor.py`:
  * Bỏ `.master("local[*]")`, bỏ `list_blobs()` và tải `/tmp`.
  * Chuyển sang **Spark Structured Streaming** đọc thẳng từ Kafka (`trigger="10 seconds"`, `maxOffsetsPerTrigger=300000`, checkpoint trên ADLS Gen2).
  * Cài đặt **1-pass `foreachBatch`** ghi đồng thời 3 tầng Delta trên `abfss://lakehouse@...`:
    * **Bronze (`bronze/iot_raw`):** raw payload + metadata Kafka.
    * **Silver (`silver/iot_cleaned`, `silver/iot_anomalies`, `silver/iot_quarantine`):** parse JSON schema cứng, tách bản ghi lỗi sang Quarantine, lọc anomaly song song bằng DataFrame.
    * **Gold (`gold/device_metrics_1m`, `gold/device_latest_state`, `gold/pipeline_kpi`):** tổng hợp 1 phút, **Delta `MERGE INTO`** (ACID Upsert) và ghi KPI mỗi batch.

**Ngày 2 — Deploy Spark 3 node Standalone & CronJob Compaction:**
* Push image `spark-processor` lên GHCR.
* Viết manifest và deploy (`deployments/kubernetes/spark/`): `spark-master` (`vm-spark-1`, UI `:8080`), **3 `spark-worker`** (`podAntiAffinity`, `2 cores / 5g RAM` trên `vm-spark-1..3`), `spark-driver` (`spark.executor.instances=3`, `spark.executor.cores=2`, `spark.executor.memory=4g`, **`spark.sql.shuffle.partitions=12`**).
* Viết `services/spark-processor/maintenance.py` + K8s CronJob chạy `OPTIMIZE ... ZORDER BY (device_id)` và `VACUUM RETAIN 24 HOURS`.

**Ngày 3–4 — Tối ưu hiệu năng, Test Failover Spark & Tài liệu Lakehouse:**
* Tuning micro-batch giữ thời gian xử lý batch trong chu kỳ xử lý (15s) khi chạy đến 15k msg/s cùng Hoàng.
* Viết `docs/lakehouse-medallion.md` và kiểm chứng Delta Time Travel.

**Tiêu chí bàn giao:**
* Spark UI (`:8080`) hiển thị đủ 3 Workers chạy song song; batch nằm trong chu kỳ xử lý 15s ở tải 15k msg/s.
* Dữ liệu ghi đủ Bronze/Silver/Gold + Quarantine trên ADLS Gen2; kiểm chứng được Delta Time Travel.

---

### 👤 4. Tuyền — Dashboard `delta-rs`, Hỗ trợ Sub 4 & Báo cáo Nghiệm thu

**Ngày 1 — Hỗ trợ Sub 4 & Viết Dashboard đọc Delta Gold:**
* Chạy `check-student-subs.ps1` cho Sub 4 và gửi thông tin để Lân dựng `vm-spark-2`, `vm-spark-3`.
* Nhận hợp đồng Schema 3 bảng Gold từ Hải; cập nhật `services/dashboard/requirements.txt` thêm `deltalake` (`delta-rs`) và `pyarrow`.
* Sửa `services/dashboard/dashboard.py` đọc trực tiếp `gold/device_latest_state`, `gold/pipeline_kpi`, `gold/device_metrics_1m` (hỗ trợ cả đường dẫn local khi test và `abfss://` trên Azure).

**Ngày 2 — Hoàn thiện giao diện & Deploy Dashboard:**
* Nâng cấp UI cho tải lớn:
  * Biểu đồ đường **Throughput (msg/s) & Spark Batch Duration** theo thời gian từ `gold/pipeline_kpi`.
  * Giới hạn biểu đồ cột hiển thị **Top-30 thiết bị** nóng/rung cao nhất + bảng tra cứu có tìm kiếm.
  * Thêm tab **Lakehouse Time Travel** cho phép chọn số `Version` lịch sử của bảng Delta Gold để xem lại dữ liệu quá khứ.
* Cập nhật `deployments/kubernetes/dashboard/deployment.yaml` gắn ADLS Gen2 Secret, build/push image và deploy lên `vm-edge`.

**Ngày 3–4 — Ghi nhận Benchmark & Hoàn thiện Tài liệu:**
* Kiểm tra Dashboard realtime trong buổi chạy tích hợp Ngày 3; theo dõi Cost Management trên Sub 4.
* Phối hợp cùng Hoàng và Hải trong buổi benchmark Ngày 4 để tổng hợp bảng số liệu đối chiếu (50 msg/s vs 5k / 15k msg/s) và bài failover Kafka, ảnh chụp Dashboard / Spark UI / Kafbat UI vào `docs/benchmark-report.md`.
* Cập nhật `README.md` (kiến trúc mới, hướng dẫn chạy local và bật/tắt cụm Azure).

**Tiêu chí bàn giao:**
* Dashboard tải mượt (< 1 giây) với ≥ 1,000 sensors, hiển thị đầy đủ KPI Throughput/Lag, cảnh báo và Delta Time Travel.
* Hoàn thiện `docs/benchmark-report.md` và `README.md` sẵn sàng cho buổi bảo vệ.

---

## 3. Các mốc đồng bộ nhanh (Daily Sync — 10 phút/lần)

| Mốc | Thời điểm | Nội dung cần chốt ngay |
|---|---|---|
| **Sync 1** | Sáng Ngày 1 (10:00) | Chốt 1 Region chung (`malaysiawest` / `eastasia`); Hải gửi Schema 3 bảng Gold cho Tuyền & chốt JSON format với Hoàng. |
| **Sync 2** | Trưa Ngày 2 (12:00) | Lân bàn giao cụm K3s 7 node `Ready` + K8s Secret ADLS Gen2 để Hoàng, Hải, Tuyền deploy ngay trong buổi chiều. |
| **Sync 3** | Sáng Ngày 3 (09:00) | Kiểm tra thông luồng E2E đầu tiên trên Azure; chốt danh sách lỗi cần fix trước khi chạy stress-test chiều Ngày 3. |
| **Sync 4** | Chiều Ngày 4 (16:00) | Chốt số liệu benchmark, ảnh chụp failover, rà soát `docs/benchmark-report.md` & `README.md`, tắt cụm giữ credit. |
