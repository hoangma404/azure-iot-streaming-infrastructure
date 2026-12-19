# Hướng dẫn triển khai Kubernetes (K3s)

Tài liệu này hướng dẫn triển khai toàn bộ workload của nền tảng IoT Streaming Lakehouse lên cụm K3s 7 node thống nhất trong namespace `iot-streaming`. Các bước dựng 8 VM, VNet Peering và cài K3s được mô tả riêng tại [multi-sub-networking.md](multi-sub-networking.md).

## 1. Tài nguyên nền và Secret

Chạy trên `vm-edge` sau khi `kubectl get nodes` hiển thị đủ 7 node `Ready` (`vm-edge`, `vm-kafka-1..3`, `vm-spark-1..3`):

```bash
kubectl apply -f deployments/kubernetes/base/namespace.yaml
kubectl apply -f deployments/kubernetes/base/kafka-local-storageclass.yaml
```

Tạo 2 Kubernetes Secret trong namespace `iot-streaming` theo mẫu tại `deployments/kubernetes/base/secrets-template.yaml`:
* `adls-credentials`: chứa `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_FILESYSTEM`, `AZURE_AUTH_MODE=oauth`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`.
* `ghcr-credentials`: `docker-registry` Secret để kéo ảnh từ `ghcr.io/hoangma404/*` (nếu package ở chế độ private).

## 2. Triển khai cụm Kafka 3 node KRaft (Strimzi)

Cài Strimzi Operator theo dõi namespace `iot-streaming`, sau đó áp dụng cụm Kafka 3 node, topic và Kafbat UI:

```bash
kubectl create -f "https://strimzi.io/install/latest?namespace=iot-streaming" -n iot-streaming
kubectl apply -f deployments/kubernetes/kafka/kafka.yaml
kubectl apply -f deployments/kubernetes/kafka/kafka-topic.yaml
kubectl apply -f deployments/kubernetes/kafka/kafbat-ui.yaml
```

Kiểm tra cụm Kafka đạt trạng thái `Ready` và 3 PVC gắn vào 3 Local PV 60 GiB (`pv-kafka-1..3`):

```bash
kubectl -n iot-streaming get kafka,kafkatopic,pvc,pods -l strimzi.io/cluster=iot-kafka -o wide
```

## 3. Triển khai tầng thu nhận (EMQX và MQTT Bridge)

```bash
kubectl apply -f deployments/kubernetes/emqx/emqx.yaml
kubectl apply -f deployments/kubernetes/mqtt-bridge/deployment.yaml
```

* `emqx` chạy 1 pod trên `vm-edge`, lắng nghe cổng nội bộ `1883` và TLS `8883` (NodePort `31884`). Khi cần chạy benchmark nội bộ không TLS từ `vm-loadgen`, có thể mở thêm NodePort `31883` cho service `emqx`.
* `mqtt-bridge` chạy 3 replica trên `vm-edge`, kết nối `emqx:1883` qua Shared Subscription `$share/iot-bridge/iot/sensors/data` và đẩy vào `iot-kafka-kafka-bootstrap.iot-streaming.svc.cluster.local:9092`.

## 4. Triển khai cụm Spark 3 node và CronJob bảo trì

```bash
kubectl apply -f deployments/kubernetes/spark/spark-master.yaml
kubectl apply -f deployments/kubernetes/spark/spark-worker.yaml
kubectl apply -f deployments/kubernetes/spark/spark-driver.yaml
kubectl apply -f deployments/kubernetes/spark/spark-maintenance-cronjob.yaml
```

* `spark-master` chạy trên `vm-spark-1` (cổng `7077`, Web UI `8080`).
* `spark-worker` chạy 3 pod phân bố lên `vm-spark-1..3` nhờ `podAntiAffinity`, mỗi worker cấp `2 cores / 5g RAM`.
* `spark-driver` chạy luồng Structured Streaming (`PROCESS_INTERVAL=15`, `MAX_OFFSETS_PER_TRIGGER=300000`, `SPARK_SHUFFLE_PARTITIONS=12`, limit `2560Mi` RAM).
* `spark-maintenance` chạy định kỳ mỗi 30 phút ở chế độ `local[2]` để thực thi `OPTIMIZE ZORDER BY (device_id)` và `VACUUM RETAIN 24 HOURS`.

## 5. Triển khai Dashboard

```bash
kubectl apply -f deployments/kubernetes/dashboard/deployment.yaml
```

Dashboard chạy trên `vm-edge` tại cổng container `8501`, mở ra ngoài qua NodePort `32006` (`http://<VM_EDGE_PUBLIC_IP>:32006`) và đọc trực tiếp 3 bảng Gold từ ADLS Gen2 bằng `deltalake`.

## 6. Kiểm tra tổng thể

```bash
kubectl -n iot-streaming get pods,svc -o wide
```

Mọi workload cần ở trạng thái `Running` và `Ready` trước khi chạy kiểm thử tải bằng `scripts/run-benchmark.sh`.
