# Kiến trúc hệ thống

Tài liệu này mô tả kiến trúc IoT Streaming Lakehouse đang triển khai trong repository. Xem thêm [README](../README.md), [triển khai Kubernetes](kubernetes-deployment.md), [Spark và Lakehouse Medallion](lakehouse-medallion.md) và [hạ tầng 4 Subscription](multi-sub-networking.md).

## Tổng quan hạ tầng

Hệ thống chạy trên một cụm K3s thống nhất gồm 7 node trải trên 4 Subscription Azure tại vùng `eastasia`, kết nối bằng VNet Peering Full-Mesh (6 cặp hai chiều) cùng một máy ảo sinh tải nội bộ (`vm-loadgen`) và một Storage Account ADLS Gen2 (`stiotlakehouse2026lan`).

| Subscription | VNet CIDR | Máy ảo (`Standard_B2as_v2`) | Vai trò trong cụm |
|---|---|---|---|
| Sub 1 | `10.10.0.0/16` | `vm-edge`, `vm-loadgen` | K3s Server (`workload=edge`, 1 Public IP duy nhất), EMQX, 3 MQTT Bridge, Dashboard, Kafbat UI, nút sinh tải và ADLS Gen2 |
| Sub 2 | `10.20.0.0/16` | `vm-kafka-1`, `vm-kafka-2` | K3s Agent (`workload=kafka`), 2 broker Kafka kèm 2 đĩa dữ liệu 64 GiB SSD E6 (XFS `/mnt/kafka-data`) |
| Sub 3 | `10.30.0.0/16` | `vm-kafka-3`, `vm-spark-1` | Broker Kafka thứ 3 (kèm đĩa 64 GiB SSD E6) và Spark Master / Worker 1 |
| Sub 4 | `10.40.0.0/16` | `vm-spark-2`, `vm-spark-3` | K3s Agent (`workload=spark`), Spark Worker 2 và 3 |

```mermaid
flowchart LR
    GEN["Load Generator<br/>vm-loadgen"] -->|"MQTT"| EMQX["EMQX 5.8<br/>vm-edge"]
    EMQX -->|"Shared Sub (QoS 0)"| BRIDGE["MQTT-Kafka Bridge<br/>3 replicas · LZ4"]
    BRIDGE -->|"12 partitions · RF=3"| KAFKA[("Kafka 3-Node KRaft<br/>Strimzi · 60Gi XFS")]
    KAFKA -->|"Structured Streaming<br/>Trigger 15s"| SPARK["Spark Standalone 3-Node<br/>1 Master · 3 Workers (6 cores)"]

    subgraph ADLS["ADLS Gen2 · stiotlakehouse2026lan · Hot · HNS"]
        BRONZE[("Bronze Delta<br/>iot_raw")]
        SILVER[("Silver Delta<br/>iot_cleaned · iot_anomalies · iot_quarantine")]
        GOLD[("Gold Delta<br/>device_latest_state · device_metrics_1m · pipeline_kpi")]
    end

    SPARK -->|"foreachBatch (song song)"| BRONZE
    SPARK --> SILVER
    SPARK -->|"MERGE / Append"| GOLD
    GOLD -->|"delta-rs"| DASH["Streamlit Dashboard<br/>NodePort 32006"]
```

## Luồng dữ liệu

1. `data_generator.py` chạy đa tiến trình trên `vm-loadgen` (hỗ trợ cả chế độ MQTT và Kafka Direct), mô phỏng 100 đến 1.000 cảm biến với 4% bản ghi bất thường (nhiệt độ >= 40 hoặc độ rung >= 1.0) và khoảng 0,5% bản ghi lỗi định dạng.
2. EMQX 5.8 trên `vm-edge` nhận dữ liệu ở cổng nội bộ `1883` (hoặc TLS `8883` qua NodePort `31884`) và chia đều cho 3 pod `mqtt-bridge` qua MQTT v5 Shared Subscription `$share/iot-bridge/iot/sensors/data`.
3. Các pod `mqtt-bridge` chuyển tiếp trực tiếp mảng byte thô (không parse JSON thừa), gom lô và nén LZ4 (`linger.ms=20`, `batch.size=131072`) rồi gửi vào topic `iot-sensor-data`.
4. Cụm Kafka 3 node KRaft (Strimzi Operator v1) lưu sự kiện trong 12 partition với `replication.factor=3`, `min.insync.replicas=2` và thời gian lưu giữ 2 giờ (tối đa 10 GiB/partition).
5. Cụm Spark Standalone 3 node đọc trực tiếp từ Kafka theo chu kỳ `PROCESS_INTERVAL=15` giây (`maxOffsetsPerTrigger=300000`). Trong mỗi micro-batch, Spark ghi song song bằng `ThreadPoolExecutor` ra 6 bảng Delta trên ADLS Gen2 (`bronze/iot_raw`, `silver/iot_cleaned`, `silver/iot_anomalies`, `silver/iot_quarantine`, `gold/device_latest_state`, `gold/device_metrics_1m`, `gold/pipeline_kpi`).
6. Dashboard Streamlit dùng thư viện `deltalake` (`delta-rs`) đọc trực tiếp 3 bảng Gold từ ADLS Gen2 mà không đi qua Spark, hiển thị realtime KPI, xu hướng theo phút và Delta Time Travel.

## Xác thực và bảo mật

* Truy cập ADLS Gen2 xuyên 4 Subscription dùng OAuth2 Service Principal (quyền `Storage Blob Data Contributor`) lưu tập trung trong Kubernetes Secret `adls-credentials` thuộc namespace `iot-streaming`.
* Duy nhất `vm-edge` gắn Public IP tĩnh; NSG `vm-edge-nsg` chỉ mở cổng `22`, `31884` và `32006` cho danh sách IP được phép.
* Toàn bộ 8 VM gắn lịch Auto-Shutdown lúc 23:00 (`SE Asia Standard Time`) và hỗ trợ bật tắt đồng bộ qua `scripts/cluster-power.ps1`.

## Thành phần legacy

Các thư mục `infra/legacy/`, `services/legacy/` (`iot-hub-bridge`, `storage-consumer`), `deployments/kubernetes/legacy-mosquitto/`, `deployments/kubernetes/legacy-storage-consumer/` và `deployments/legacy-docker-compose/` chỉ lưu giữ để đối chiếu lịch sử, không tham gia luồng xử lý hiện hành.
