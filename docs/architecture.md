# Kiến trúc hệ thống

Tài liệu này mô tả kiến trúc được khai báo trong repository và các quyết
định đã xác nhận. Nó không xác nhận trạng thái hiện thời của tài nguyên
Azure hoặc các workload đang chạy. Xem thêm [README](../README.md) và
[hướng dẫn triển khai Kubernetes](kubernetes-deployment.md).

## Phạm vi kiến trúc đang hoạt động

Hệ thống hiện có hai môi trường K3s độc lập:

- **Máy Windows của người dùng:** chạy Sensor Generator. Generator không
  chạy trên VM và không được triển khai lên Kubernetes.
- **Main VM:** K3s chạy Mosquitto, MQTT-to-Kafka Bridge, Kafka, Storage
  Consumer và Streamlit Dashboard trong namespace `iot-streaming`.
- **Spark VM:** một cụm K3s riêng chạy Spark Processor trong namespace
  `iot-streaming`.
- **Azure Blob Storage:** chứa dữ liệu thô, kết quả xử lý và bản ghi bất
  thường.

```mermaid
flowchart LR
    subgraph WINDOWS["Windows của người dùng"]
        GEN["Sensor Generator"]
    end

    subgraph MAIN["Main VM · K3s · iot-streaming"]
        MOSQ["Mosquitto"]
        BRIDGE["MQTT-to-Kafka Bridge"]
        KAFKA[("Kafka · 1 broker · 3 partitions")]
        CONSUMER["Storage Consumer"]
        DASH["Streamlit Dashboard"]
        MOSQ --> BRIDGE --> KAFKA --> CONSUMER
    end

    subgraph BLOB["Azure Blob Storage · stiotstreaming2026"]
        RAW[("iot-raw")]
        PROCESSED[("iot-processed")]
        ANOMALIES[("iot-anomalies")]
    end

    subgraph SPARK["Spark VM · K3s · iot-streaming"]
        PROCESSOR["Spark Processor"]
    end

    GEN -->|"MQTT over TLS"| MOSQ
    CONSUMER -->|"JSONL"| RAW
    RAW -->|"Polling / micro-batch"| PROCESSOR
    PROCESSOR --> PROCESSED
    PROCESSOR --> ANOMALIES
    PROCESSED --> DASH
```

## Luồng dữ liệu

1. Generator mô phỏng cảm biến và gửi JSON qua MQTT. Payload gồm
   `device_id`, `timestamp`, `temperature`, `humidity` và `vibration`.
   Kết nối từ Windows tới broker sử dụng TLS.
2. Mosquitto nhận topic `iot/sensors/data`. MQTT Bridge trong Main VM
   subscribe topic này qua listener nội bộ của broker và chuyển thông
   điệp sang Kafka.
3. Kafka lưu thông điệp trong topic `iot-sensor-data`. Manifest khai báo
   một broker và ba partition; không có cấu hình HA được khai báo.
4. Storage Consumer đọc topic và ghi batch JSON Lines vào container
   `iot-raw`. Mặc định batch có tối đa 250 bản ghi hoặc được flush sau
   5 giây. Consumer upload blob trước khi commit Kafka offsets; đây
   không phải cam kết exactly-once.
5. Spark Processor polling các blob raw mới, xử lý theo micro-batch, cập
   nhật state và ghi bản tổng hợp `latest/summary.json` trong
   `iot-processed`. Nó cũng ghi các bản ghi bất thường vào
   `iot-anomalies`.
6. Dashboard đọc `latest/summary.json` và làm mới giao diện định kỳ.

Đây là xử lý polling/micro-batch, không phải Spark Structured Streaming.
Các giá trị cấu hình được khai báo hiện tại gồm `PROCESS_INTERVAL=10`
trong manifest Kubernetes của Spark, ngưỡng nhiệt độ `40`, ngưỡng rung
`1.0`, và cửa sổ hoạt động 5 phút. Compose dùng interval mặc định 15
giây; Compose là lựa chọn tham khảo, không phải cấu hình K3s hiện tại.

## Thành phần và giao tiếp

| Thành phần | Nơi chạy | Vai trò / thông tin xác minh từ repository |
|---|---|---|
| Generator | Windows | Gửi topic `iot/sensors/data`; mặc định 100 sensor, chu kỳ 2 giây. Chỉ chạy trên Windows. |
| Mosquitto | Main VM | Listener MQTT nội bộ `1883`; listener TLS `8883`; Service NodePort khai báo `31884` cho TLS và `31883` cho MQTT. |
| MQTT Bridge | Main VM | Đọc MQTT nội bộ qua Service `mosquitto:1883`, ghi Kafka `kafka:9092`. |
| Kafka | Main VM | StatefulSet một replica; Bridge/Consumer cấu hình topic `iot-sensor-data`; broker mặc định ba partition. |
| Storage Consumer | Main VM | Đọc Kafka và ghi JSONL vào `iot-raw`. |
| Spark Processor | Spark VM | Đọc raw blobs, tổng hợp dữ liệu và tạo kết quả processed/anomalies. |
| Dashboard | Main VM | Đọc blob `iot-processed/latest/summary.json`; container port `8501`, Service NodePort `32006`. |

### Giao thức và topic

- Generator publish JSON lên `iot/sensors/data` qua MQTT TLS. Manifest
  khai báo NodePort `31884` ánh xạ tới Mosquitto TLS listener `8883`.
- MQTT Bridge subscribe cùng topic qua Service `mosquitto:1883` trong
  cụm Main và ghi lên Kafka topic `iot-sensor-data` tại `kafka:9092`.
  Listener `1883` là MQTT không TLS; không nhầm với TLS port `8883`.
- Kafka manifest khai báo listener `PLAINTEXT` cho broker `9092` và
  controller `9093`; không khai báo Kafka TLS/SASL.
- Dashboard Service là HTTP container port `8501`, NodePort `32006`.
  Compose Dashboard dùng host network và port mặc định `2006`; đây là hai
  cấu hình khác nhau. NodePort/NSG được khai báo không chứng minh rằng
  endpoint đã mở hoặc truy cập được từ bên ngoài VM.
- Mosquitto NodePort `31883` phục vụ MQTT không TLS. External Generator
  được hướng dẫn dùng TLS; chỉ mở cổng theo chính sách mạng đã được
  người vận hành xác minh.

### Dữ liệu xử lý

Storage Consumer ghi các record JSONL dưới prefix `raw/` trong
`iot-raw`; tên blob chứa thời điểm UTC, run ID và sequence. Nó gom tối đa
250 record hoặc flush theo mặc định 5 giây. Nếu upload lỗi, consumer retry
và chưa commit Kafka offsets; khi upload đã thành công nhưng offset commit
thất bại, record có thể được đọc lại. Đây không phải exactly-once.

Spark đọc blob mới dưới `raw/`, lọc record có `device_id`, nhiệt độ
chuyển được sang số, độ ẩm trong 0–100, độ rung số không âm và timestamp
phân tích được. Source không đặt một khoảng giới hạn riêng cho nhiệt độ.
Processor ghi state tại `iot-processed/state/spark_state.json`, summary
tại `iot-processed/latest/summary.json`, và các dòng bất thường dưới cùng
tên blob nguồn trong `iot-anomalies`. Ngưỡng bất thường mặc định là nhiệt
độ `>= 40` hoặc độ rung `>= 1.0`. Dashboard chỉ đọc summary
`latest/summary.json`; nó không đọc trực tiếp Kafka hoặc `iot-anomalies`.
State/checkpoint và summary được ghi qua hai Blob upload riêng, không
phải một transaction. Lỗi giữa hai lần ghi có thể làm state tiến trước
summary; quy trình replay/khôi phục trường hợp này không được định nghĩa
trong repository.

## Azure Storage và danh tính

Storage Account được xác nhận trong cấu hình repository là
`stiotstreaming2026`, với các container `iot-raw`, `iot-processed` và
`iot-anomalies`. Ứng dụng nhận account URL và source code dùng
`DefaultAzureCredential` nếu không đặt biến connection string.
Kiến trúc đã xác nhận sử dụng System-assigned Managed Identity,
Microsoft Entra ID và RBAC; Shared Key Authorization bị tắt. Ứng dụng
không cần Storage Account Key.

Manifest không khai báo một cơ chế liên kết danh tính pod riêng. Trước
khi vận hành, cần xác minh từng workload có thể lấy đúng danh tính và
được RBAC cho phép truy cập Blob Storage; cấu hình trong repository
không tự chứng minh khả năng truy cập identity endpoint từ pod.

## Ranh giới lỗi

| Thành phần bị gián đoạn | Ảnh hưởng có thể kết luận từ source/config | Giới hạn cần lưu ý |
|---|---|---|
| Generator | Không phát sinh reading mới; các tầng sau có thể tiếp tục xử lý dữ liệu đã nhận. | Không có queue hay retry bền vững ở Generator được khai báo. |
| Mosquitto | Generator không publish được; Bridge không nhận telemetry mới. | Không giả định broker giữ mọi message trong lúc Bridge/người gửi mất kết nối. |
| MQTT Bridge | Không chuyển message mới từ MQTT sang Kafka; Storage Consumer không nhận dữ liệu mới từ bridge. | Manifest chỉ có một replica và không khai báo probe cho Bridge. |
| Kafka | Bridge không thể giao message; consumer không đọc được topic. | Một broker/replica; không có HA. PVC local không thay thế backup hoặc replication. |
| Storage Consumer hoặc Azure Blob Storage | Raw data không được cập nhật; consumer retry upload và chỉ commit offsets sau khi xử lý batch. | Kafka retention không được cấu hình rõ trong manifest; không hứa hẹn thời gian lưu hoặc phục hồi vô hạn. |
| Spark Processor hoặc Azure Blob Storage | Raw blobs có thể tiếp tục được tạo nhưng processed/anomaly/summary không được cập nhật. | Dashboard có thể vẫn hiển thị summary cũ; không có Spark HA. |
| Dashboard | Giao diện không phục vụ hoặc không tải summary mới. | Kafka, ingest và Spark có thể tiếp tục; Dashboard không phải nơi lưu dữ liệu chính. |

## Giới hạn và thành phần legacy

- Kafka được khai báo với một broker và một replica; các Deployment
  ứng dụng cũng khai báo một replica. Không mô tả hệ thống là HA.
- Chỉ Kafka khai báo startup/readiness/liveness TCP probes và Dashboard
  khai báo HTTP readiness/liveness probes. Mosquitto, MQTT Bridge,
  Storage Consumer và Spark Processor không khai báo probes; trạng thái
  Pod `Running` không tự chứng minh đường dữ liệu hoạt động.
- Consumer chỉ commit offsets sau khi xử lý batch, có thể cần xử lý lại
  khi upload/commit gián đoạn. Không cam kết exactly-once.
- K3s trên Main VM và Spark VM là hai cụm riêng, không dùng chung
  namespace state; tạo namespace và các Secret cần thiết trên từng cụm.
- Azure IoT Hub không nằm trong kiến trúc đang hoạt động. Source
  `services/iot-hub-bridge/` và các file Terraform IoT Hub còn trong
  repository là **legacy**, không thuộc luồng dữ liệu, CI build matrix
  hoặc CD hiện tại.
- Docker Compose của Spark và Dashboard là lựa chọn thay thế/tham khảo,
  không phải kiến trúc triển khai K3s hiện tại.

## Nguồn trong repository

- [Generator](../services/generator/data_generator.py)
- [MQTT Bridge](../services/mqtt-bridge/mqtt_to_kafka.py)
- [Storage Consumer](../services/storage-consumer/kafka_to_azure.py)
- [Spark Processor](../services/spark-processor/spark_processor.py)
- [Dashboard](../services/dashboard/dashboard.py)
- [Kubernetes manifests](../deployments/kubernetes/)
- [IoT Hub Bridge legacy](../services/iot-hub-bridge/iot_hub_bridge.py)
