# Kiến trúc Xử lý Spark & Lakehouse Medallion (Delta Lake)

Tài liệu này mô tả thiết kế và hiện thực tầng xử lý phân tán Apache Spark Structured Streaming cùng mô hình Lakehouse Medallion (Bronze, Silver, Gold) trên Delta Lake và Azure Data Lake Storage Gen2 (ADLS Gen2). Xem thêm [kiến trúc hệ thống](architecture.md) và [báo cáo benchmark](benchmark-report.md).

---

## 1. Động lực nâng cấp từ phiên bản v1

| Tiêu chí | Phiên bản v1 (Legacy) | Phiên bản mới (Lakehouse Medallion) |
|---|---|---|
| Nguồn đọc | Storage Consumer ghi JSONL vào Blob → Spark poll `list_blobs()` & tải về `/tmp` | Spark Structured Streaming đọc trực tiếp từ Kafka topic `iot-sensor-data` (12 partitions) |
| Chế độ Spark | `local[*]` chạy đơn lẻ 1 pod | Cụm Spark Standalone 3 node trên K3s (1 Master + 3 Workers + 1 Driver) |
| Quản lý trạng thái | File JSON đơn (`state/spark_state.json`) & `latest/summary.json` | Checkpoint Structured Streaming (`_checkpoints`) + Transaction Log ACID (`_delta_log`) |
| Xử lý dữ liệu lỗi | Loại bỏ âm thầm (`dropped_records`) | Tách riêng sang bảng `silver/iot_quarantine` kèm lý do lỗi (`quarantine_reason`) |
| Cập nhật & đọc Dashboard | Ghi đè toàn bộ JSON; Dashboard đọc blob JSON | **Delta `MERGE INTO`** (Upsert ACID), **Z-Order Compaction**, **Time Travel**, Dashboard đọc qua `delta-rs` |

---

## 2. Luồng xử lý 1-Pass `foreachBatch`

Trong mỗi chu kỳ kích hoạt (`PROCESS_INTERVAL=15` giây, `maxOffsetsPerTrigger=300000`), Spark đọc dữ liệu mới từ Kafka **một lần duy nhất**, persist vào bộ nhớ/đĩa Executor (`MEMORY_AND_DISK`), rồi ghi đồng thời cả 3 tầng Medallion trước khi `unpersist()` để giải phóng RAM.

```mermaid
flowchart LR
    KAFKA[("Kafka · iot-sensor-data<br/>12 Partitions")] -->|"Structured Streaming<br/>Trigger 15s · maxOffsets=300k"| STAGE["raw_stage_df<br/>(persisted)"]

    STAGE --> BRONZE[("Bronze Delta<br/>bronze/iot_raw<br/>partition: ingest_date")]
    STAGE --> SPLIT{"Parse JSON & Kiểm tra<br/>Schema + Ngưỡng hợp lệ"}

    SPLIT -->|"Hợp lệ"| CLEAN[("Silver Delta<br/>silver/iot_cleaned<br/>partition: event_date")]
    SPLIT -->|"Lỗi JSON / Sai ngưỡng"| QUAR[("Silver Delta<br/>silver/iot_quarantine<br/>partition: ingest_date")]

    CLEAN -->|"temp >= 40.0 hoặc vib >= 1.0"| ANOM[("Silver Delta<br/>silver/iot_anomalies<br/>partition: event_date")]
    CLEAN -->|"Delta MERGE INTO<br/>(device_id)"| GOLD1[("Gold Delta<br/>gold/device_latest_state")]
    CLEAN -->|"Window 1m + MERGE INTO<br/>(metric_date, window_start, device_id)"| GOLD2[("Gold Delta<br/>gold/device_metrics_1m")]
    CLEAN -->|"Thống kê batch"| GOLD3[("Gold Delta<br/>gold/pipeline_kpi<br/>Append")]
```

---

## 3. Thiết kế chi tiết 3 tầng dữ liệu

### 3.1 Tầng Bronze — Dữ liệu thô (`bronze/iot_raw`)
Lưu nguyên văn payload byte chuyển chuỗi (`raw_payload`) cùng metadata từ Kafka để phục vụ truy vết và xử lý lại (replay) khi cần.

* **Cơ chế ghi:** `Append`, partition theo `ingest_date`.
* **Các cột:** `kafka_topic` (`string`), `kafka_partition` (`int`), `kafka_offset` (`long`), `kafka_timestamp` (`timestamp`), `ingest_date` (`date`), `raw_payload` (`string`).

### 3.2 Tầng Silver — Làm sạch, Bất thường & Cách ly lỗi
Payload thô được parse bằng schema cứng `SENSOR_JSON_SCHEMA` (`device_id`, `timestamp`, `temperature`, `humidity`, `vibration`) với các điều kiện hợp lệ:
* `device_id` không rỗng sau khi `trim()`.
* `event_time` parse hợp lệ sang `timestamp` UTC.
* `temperature` không null; `humidity` trong `[0.0, 100.0]`; `vibration >= 0.0`.

| Bảng Silver | Cơ chế ghi | Partition | Mô tả |
|---|---|---|---|
| `silver/iot_cleaned` | `Append` | `event_date` | Bản ghi hợp lệ, gắn thêm cờ `temperature_alert` (`>= 40.0`), `vibration_alert` (`>= 1.0`), `is_anomaly`, `kafka_partition`, `kafka_offset`, `ingest_timestamp`. |
| `silver/iot_anomalies` | `Append` | `event_date` | Tập con từ `iot_cleaned` có `is_anomaly = true`. |
| `silver/iot_quarantine` | `Append` | `ingest_date` | Cách ly bản ghi không hợp lệ, gắn `quarantine_reason` (`malformed_json`, `invalid_device_id`, `invalid_timestamp`, `out_of_range_or_null_metric`) và `quarantined_at`. |

### 3.3 Tầng Gold — Bảng tổng hợp phục vụ Dashboard (`delta-rs`)

| Bảng Gold | Cơ chế cập nhật | Khóa / Partition | Mục đích |
|---|---|---|---|
| `gold/device_latest_state` | **Delta `MERGE INTO`** | Khóa: `device_id` | Lưu thống kê tích lũy & giá trị đo mới nhất của từng sensor (23 cột). Bảo vệ dữ liệu đến trễ bằng điều kiện `src.latest_reading_time >= tgt.latest_reading_time`. |
| `gold/device_metrics_1m` | **Delta `MERGE INTO`** | Partition: `metric_date`<br/>Khóa: `(metric_date, window_start, device_id)` | Tổng hợp chỉ số theo cửa sổ 1 phút (15 cột), cộng dồn các batch cùng phút. |
| `gold/pipeline_kpi` | **`Append`** | Không partition | Ghi 1 dòng KPI hiệu năng & chất lượng sau mỗi micro-batch (19 cột): `batch_duration_sec`, `throughput_records_per_sec`, `ingest_throughput_msg_per_sec`, `data_quality_percent`, `data_freshness_lag_sec`, `active_devices_batch`, v.v. |

#### Chi tiết Schema 3 bảng Gold

<details>
<summary><strong>Bảng 1: gold/device_latest_state (23 cột)</strong></summary>

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `device_id` | `string` | Mã cảm biến (khóa chính MERGE) |
| `total_records` | `long` | Tổng số bản ghi hợp lệ tích lũy |
| `sum_temperature` | `double` | Tổng nhiệt độ tích lũy (phục vụ cộng dồn `avg`) |
| `sum_humidity` | `double` | Tổng độ ẩm tích lũy |
| `sum_vibration` | `double` | Tổng độ rung tích lũy |
| `avg_temperature` | `double` | Nhiệt độ trung bình tích lũy (°C) |
| `avg_humidity` | `double` | Độ ẩm trung bình tích lũy (%) |
| `avg_vibration` | `double` | Độ rung trung bình tích lũy |
| `min_temperature` | `double` | Nhiệt độ thấp nhất (°C) |
| `max_temperature` | `double` | Nhiệt độ cao nhất (°C) |
| `min_humidity` | `double` | Độ ẩm thấp nhất (%) |
| `max_humidity` | `double` | Độ ẩm cao nhất (%) |
| `max_vibration` | `double` | Độ rung cao nhất |
| `latest_temperature` | `double` | Nhiệt độ ở lần đo mới nhất (°C) |
| `latest_humidity` | `double` | Độ ẩm ở lần đo mới nhất (%) |
| `latest_vibration` | `double` | Độ rung ở lần đo mới nhất |
| `latest_reading_time` | `timestamp` | Thời điểm đo mới nhất của sensor (UTC) |
| `temperature_alert_records` | `long` | Tổng số lần vượt ngưỡng nhiệt độ |
| `vibration_alert_records` | `long` | Tổng số lần vượt ngưỡng độ rung |
| `temperature_alert` | `boolean` | Lần đo mới nhất có đang vượt ngưỡng nhiệt độ không |
| `vibration_alert` | `boolean` | Lần đo mới nhất có đang vượt ngưỡng độ rung không |
| `last_seen` | `timestamp` | Lần cuối nhận bản ghi hợp lệ (UTC) |
| `updated_at` | `timestamp` | Thời điểm Spark cập nhật dòng này (UTC) |

</details>

<details>
<summary><strong>Bảng 2: gold/pipeline_kpi (19 cột)</strong></summary>

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `batch_id` | `long` | ID tăng dần của micro-batch |
| `recorded_at` | `timestamp` | Thời điểm hoàn tất batch (UTC) |
| `batch_duration_sec` | `double` | Thời gian Spark xử lý xong batch (giây) |
| `process_interval_sec` | `int` | Chu kỳ xử lý mục tiêu (hiện cấu hình `15` giây) |
| `within_processing_interval` | `boolean` | `true` nếu `batch_duration_sec < process_interval_sec` |
| `raw_records_batch` | `long` | Tổng message đọc từ Kafka trong batch |
| `valid_records_batch` | `long` | Số bản ghi hợp lệ (`silver/iot_cleaned`) |
| `quarantine_records_batch` | `long` | Số bản ghi lỗi (`silver/iot_quarantine`) |
| `anomaly_records_batch` | `long` | Số bản ghi bất thường (`silver/iot_anomalies`) |
| `temperature_alert_records_batch` | `long` | Số bản ghi vượt ngưỡng nhiệt độ trong batch |
| `vibration_alert_records_batch` | `long` | Số bản ghi vượt ngưỡng độ rung trong batch |
| `throughput_records_per_sec` | `double` | `valid_records_batch / batch_duration_sec` |
| `ingest_throughput_msg_per_sec` | `double` | `raw_records_batch / batch_duration_sec` |
| `data_quality_percent` | `double` | `valid_records_batch * 100.0 / raw_records_batch` |
| `max_event_time` | `timestamp` | Event timestamp mới nhất trong batch (UTC) |
| `data_freshness_lag_sec` | `double` | Độ trễ dữ liệu từ lúc sinh tới lúc ghi xong (giây) |
| `active_devices_batch` | `long` | Số thiết bị gửi dữ liệu trong batch |
| `temperature_alert_threshold` | `double` | Ngưỡng cảnh báo nhiệt độ (mặc định `40.0`) |
| `vibration_alert_threshold` | `double` | Ngưỡng cảnh báo độ rung (mặc định `1.0`) |

</details>

<details>
<summary><strong>Bảng 3: gold/device_metrics_1m (15 cột)</strong></summary>

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `metric_date` | `date` | Ngày UTC (cột partition) |
| `window_start` | `timestamp` | Mốc bắt đầu cửa sổ 1 phút (UTC) |
| `window_end` | `timestamp` | Mốc kết thúc cửa sổ 1 phút (UTC) |
| `device_id` | `string` | Mã cảm biến |
| `records` | `long` | Số bản ghi hợp lệ trong phút |
| `sum_temperature` | `double` | Tổng nhiệt độ trong phút |
| `sum_humidity` | `double` | Tổng độ ẩm trong phút |
| `sum_vibration` | `double` | Tổng độ rung trong phút |
| `avg_temperature` | `double` | Nhiệt độ trung bình (°C) |
| `min_temperature` | `double` | Nhiệt độ thấp nhất (°C) |
| `max_temperature` | `double` | Nhiệt độ cao nhất (°C) |
| `avg_humidity` | `double` | Độ ẩm trung bình (%) |
| `avg_vibration` | `double` | Độ rung trung bình |
| `max_vibration` | `double` | Độ rung cao nhất |
| `anomaly_count` | `long` | Số bản ghi bất thường trong phút |

</details>

---

## 4. Triển khai trên K3s, Xác thực ADLS Gen2 & Bảo trì Delta

### 4.1 Đóng gói Image & Chuyển đổi Local / Azure
* [Dockerfile](../services/spark-processor/Dockerfile) đóng gói `pyspark==3.5.5`, `delta-spark==3.2.1` và tải sẵn toàn bộ JAR (`spark-sql-kafka-0-10_2.12:3.5.5`, `delta-spark_2.12:3.2.1`, `hadoop-azure:3.3.4`) vào `pyspark/jars` ngay lúc build.
* [common.py](../services/spark-processor/common.py) tự chọn đường dẫn:
  * **Local (`docker-compose.local.yml`):** dùng `LAKEHOUSE_BASE_PATH=/lakehouse` (mount `./local-lakehouse`).
  * **Azure K3s:** đọc K8s Secret `adls-credentials` (`AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_FILESYSTEM`, `AZURE_AUTH_MODE=oauth` hoặc `sas`) để cấu hình Hadoop ABFS tới `abfss://lakehouse@stiotlakehouse2026lan.dfs.core.windows.net`.

### 4.2 Cụm Spark Standalone 3 Node (`deployments/kubernetes/spark/`)
Các VM `vm-spark-1..3` (`Standard_B2as_v2`, 2 vCPU / 8 GiB RAM) mang label `workload=spark` và taint `workload=spark:NoSchedule`, nên toàn bộ pod Spark đều cấu hình `nodeSelector` + `tolerations`:

| Thành phần | File Manifest | Phân bổ & Tài nguyên | Ghi chú kỹ thuật |
|---|---|---|---|
| **Spark Master** | [spark-master.yaml](../deployments/kubernetes/spark/spark-master.yaml) | 1 pod ưu tiên `vm-spark-1` (`250m–500m` CPU, `512Mi–1Gi` RAM) | Bind `--host ${POD_IP}`, Service `spark-master` (`7077`, UI `8080`) |
| **Spark Workers** | [spark-worker.yaml](../deployments/kubernetes/spark/spark-worker.yaml) | 3 pods (`podAntiAffinity` 1 pod/VM), khai báo `2 cores / 5g RAM` | `RollingUpdate maxSurge: 0` để tránh kẹt node khi cập nhật |
| **Spark Driver** | [spark-driver.yaml](../deployments/kubernetes/spark/spark-driver.yaml) | 1 pod ưu tiên tránh `vm-spark-1` (`250m–1000m` CPU, `768Mi–1536Mi` RAM) | Headless Service + `spark.driver.host=${POD_IP}`; `3 executors × 2 cores / 4g RAM`, `spark.sql.shuffle.partitions=12` |
| **CronJob Compaction** | [spark-maintenance-cronjob.yaml](../deployments/kubernetes/spark/spark-maintenance-cronjob.yaml) | Chạy mỗi 30 phút (`*/30 * * * *`) | Chạy `SPARK_MASTER=local[2]` để không tranh 6/6 cores của Streaming job |

### 4.3 Compaction, Vacuum & Time Travel (`maintenance.py`)
* [maintenance.py](../services/spark-processor/maintenance.py) thực hiện `OPTIMIZE ... ZORDER BY (device_id)` cho các bảng truy vấn theo cảm biến (`silver_cleaned`, `silver_anomalies`, `gold_device_latest_state`, `gold_device_metrics_1m`) và `OPTIMIZE` cho `bronze_raw`, `gold_pipeline_kpi`.
* Tắt guard 168 giờ (`spark.databricks.delta.retentionDurationCheck.enabled=false`) để chạy `VACUUM RETAIN 24 HOURS` dọn file cũ không còn tham chiếu.
* Mỗi lần `MERGE INTO` / `WRITE` trên các bảng Gold tạo ra một version mới trong `_delta_log`, cho phép Dashboard (`delta-rs`) đọc lại trạng thái quá khứ theo `version`.

---

## 5. Kết quả kiểm chứng

### 5.1 Kiểm chứng Local (`docker-compose.local.yml`)
* **Pipeline Streaming (`batch=0` catch-up & `batch=1`):**
  * `batch=0`: đọc `91,750` bản ghi hợp lệ (`3,631` anomaly, `50` sensors, `throughput_records_per_sec=2790.196` rec/s).
  * `batch=1`: đọc `900` bản ghi hợp lệ (`23` anomaly).
* **Kiểm chứng cách ly dữ liệu lỗi (`silver/iot_quarantine`):**
  * Gửi 4 bản ghi lỗi vào Kafka topic `iot-sensor-data` (JSON hỏng `{not_valid_json`, `device_id` rỗng, `timestamp` sai định dạng `bad-time`, `humidity=150.0` & `vibration=-0.5` ngoài ngưỡng) cùng dữ liệu hợp lệ ở `batch=12`:
  * Kết quả: `[SPARK] batch=12 raw=255 valid=251 quarantine=4 anomalies=15 duration=20.468s` — Spark tách đủ 4 bản ghi lỗi sang Delta table `silver/iot_quarantine` mà không gián đoạn luồng streaming.
* **Compaction & Vacuum (`maintenance.py` chạy thực tế trên `local-lakehouse/`):**

| Bảng Delta | Thao tác | File trước nén (removed) | File sau nén (added) | Thời gian |
|---|---|---:|---:|---:|
| `bronze/iot_raw` | `OPTIMIZE + VACUUM(24h)` | 105 | 2 | 80.67s |
| `silver/iot_cleaned` | `OPTIMIZE ZORDER BY (device_id) + VACUUM(24h)` | 105 | 2 | 61.74s |
| `silver/iot_anomalies` | `OPTIMIZE ZORDER BY (device_id) + VACUUM(24h)` | 96 | 2 | 48.98s |
| `gold/device_latest_state` | `OPTIMIZE ZORDER BY (device_id) + VACUUM(24h)` | 1 | 1 | 50.86s |
| `gold/device_metrics_1m` | `OPTIMIZE ZORDER BY (device_id) + VACUUM(24h)` | 25 | 2 | 44.80s |
| `gold/pipeline_kpi` | `OPTIMIZE + VACUUM(24h)` | 11 | 1 | 43.68s |

### 5.2 Kiểm chứng trên cụm Azure K3s 7 node
* [x] Cụm Spark 3 node (`vm-spark-1..3`, tổng 6 cores) chạy ổn định trên K3s, kết nối trực tiếp Kafka 3 node.
* [x] Thời gian xử lý micro-batch đạt dưới chu kỳ `15` giây ở mốc 50 msg/s (`7,43s`) và 5.000 msg/s (`11,32s`); tại 15.000 msg/s đạt `12.455 rec/s` (đỉnh quan sát ~20.000 msg/s).
* [x] Đã kiểm chứng `OPTIMIZE`, `VACUUM` và Delta Time Travel trên ADLS Gen2 `stiotlakehouse2026lan` (`1.977` phiên bản, hơn `28,77 triệu` bản ghi tích lũy). Chi tiết xem tại [docs/benchmark-report.md](benchmark-report.md).
