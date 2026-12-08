# Triển khai Kubernetes

Hướng dẫn này dựa trên manifest trong repository. Không áp dụng toàn bộ
thư mục `deployments/kubernetes` lên một cụm: **Main VM và Spark VM là
hai môi trường K3s riêng biệt**. Generator chỉ chạy trên máy Windows,
không có Deployment Kubernetes. Xem [kiến trúc](architecture.md) và
[README](../README.md).

Các lệnh bên dưới là hướng dẫn, chưa được chạy. Trước khi thực hiện, người
vận hành phải xác minh đúng context, quyền truy cập, cấu hình mạng, Secret,
image tag và khả năng truy cập Azure Storage.

## Trước khi bắt đầu

### Công cụ và điều kiện tiên quyết

- Máy quản trị có `kubectl` phù hợp với các cụm K3s và kubeconfig/context
  được cấp quyền. Tên context không được cố định trong repository.
- Chạy các lệnh `kubectl` từ thư mục gốc repository để các đường dẫn
  `.\deployments\...` khớp.
- Mỗi VM phải có K3s và quyền điều khiển cụm; CD từ xa cần SSH và
  non-interactive `sudo -n k3s kubectl`.
- Kiểm tra StorageClass `local-path` và provisioner trước khi tạo PVC.
  Manifest không khai báo PersistentVolume (PV) tĩnh; nó chỉ khai báo
  PVC. Bind/PV thực tế phụ thuộc provisioner có trên cụm.
- Operator cần xác minh quyền Managed Identity/RBAC, Azure network path,
  NSG/firewall và trạng thái resource trước khi triển khai.
- Generator chạy trên Windows; source/Dockerfile dùng Python 3.11 và
  dependency trong `services\generator\requirements.txt`. Đây không phải
  workload Kubernetes. Docker chỉ cần nếu tự build image; không cần nếu
  dùng image tag đã publish.

1. Xác định context thực tế cho từng cụm bằng `kubectl config get-contexts`.
   Tên context không được quy định trong repository.
2. Trước mỗi thao tác, xác nhận context và cụm đích; không dựa vào context
   mặc định:

   ```powershell
   kubectl --context "<MAIN_CONTEXT>" cluster-info
   kubectl --context "<SPARK_CONTEXT>" cluster-info
   ```

   Sau khi namespace đã được tạo, xác nhận namespace trên từng cluster:

   ```powershell
   kubectl --context "<MAIN_CONTEXT>" get namespace iot-streaming
   kubectl --context "<SPARK_CONTEXT>" get namespace iot-streaming
   ```

3. Xác minh từng VM đã có K3s, quyền `kubectl` cần thiết, StorageClass
   `local-path`, quyền truy cập Blob Storage bằng Managed Identity/RBAC,
   cùng các firewall/NSG rule cần thiết.
4. Cung cấp các Kubernetes Secret ngoài repository. Không ghi giá trị
   Secret vào tài liệu, source, manifest đã commit, command log hoặc
   output được chia sẻ:

   | Cụm | Secret | Nội dung/key được manifest tham chiếu |
   |---|---|---|
   | Main | `ghcr-credentials` | Thông tin pull các image GHCR riêng tư. |
   | Spark | `ghcr-credentials` | Thông tin pull image GHCR riêng tư; Secret phải được tạo riêng trong cụm này. |
   | Main | `mosquitto-runtime` | `passwordfile`, `ca.crt`, `server.crt`, `server.key`. |
   | Main | `mqtt-bridge-credentials` | `MQTT_BRIDGE_USERNAME`, `MQTT_BRIDGE_PASSWORD`. |

   Các Secret không được tạo bởi manifest trong repository. Chỉ kiểm tra
   sự tồn tại và metadata; không in nội dung Secret. Sau khi xác định đúng
   context, có thể kiểm tra tên và loại secret mà không truy xuất data:

   ```powershell
   kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get secret ghcr-credentials -o 'custom-columns=NAME:.metadata.name,TYPE:.type'
   kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get secret ghcr-credentials -o 'custom-columns=NAME:.metadata.name,TYPE:.type'
   ```

   Lỗi pull vẫn có thể xảy ra nếu Secret sai type/nội dung/quyền; kiểm tra
   Pod events để xác minh thực tế. Không chạy `kubectl get secret -o yaml`
   hoặc lệnh nào in `.data`.
5. Chọn image/tag đã được publish và xác minh tag có thể pull được. Các
   manifest hiện khai báo tag `latest`; CD có thể triển khai tag cụ thể.
   Việc deploy tag `latest` không bảo đảm tag đó đang trỏ tới phiên bản
   mong muốn.

### Registry và tài nguyên khai báo

| Workload | Image trong manifest | Pull policy / registry Secret |
|---|---|---|
| MQTT Bridge | `ghcr.io/hoangma404/iot-mqtt-bridge:latest` | `Always`, `ghcr-credentials` |
| Storage Consumer | `ghcr.io/hoangma404/iot-storage-consumer:latest` | `Always`, `ghcr-credentials` |
| Dashboard | `ghcr.io/hoangma404/iot-dashboard:latest` | `Always`, `ghcr-credentials` |
| Spark Processor | `ghcr.io/hoangma404/iot-spark-processor:latest` | `Always`, `ghcr-credentials` |
| Kafka | `docker.io/apache/kafka:4.0.0` | `IfNotPresent`, image public |
| Mosquitto | `docker.io/library/eclipse-mosquitto:2` | `IfNotPresent`, image public |

CI có thể publish thêm `sha-<40-character commit SHA>` tag cho bốn ứng
dụng; manifest ban đầu hiện tham chiếu `latest`. CD cập nhật Deployment
ứng dụng với tag người vận hành chọn. Kafka và Mosquitto không nằm trong
CD. Generator image được CI build/publish nhưng không có Kubernetes
manifest và không được triển khai lên K3s.

| Resource | Manifest | Vai trò / lưu ý |
|---|---|---|
| Namespace `iot-streaming` | `namespace.yaml` | Phải tạo riêng trên Main và Spark cluster. |
| ConfigMap `mosquitto-config` | `mosquitto/config-and-services.yaml` | Broker config và ACL. |
| Secret `mosquitto-runtime` | Không được manifest tạo | Password file và TLS CA/server certificates, mount vào Mosquitto. |
| Secret `mqtt-bridge-credentials` | Không được manifest tạo | MQTT Bridge username/password keys. |
| Secret `ghcr-credentials` | Không được manifest tạo | Image pull secret; tạo riêng trong namespace trên mỗi cluster. |
| PVC `kafka-data` | `kafka/kafka.yaml` | Request 5 GiB, `local-path`, mount Kafka data. |
| PVC `mosquitto-data` | `mosquitto/pvc.yaml` | Request 1 GiB, `local-path`, mount Mosquitto persistence. |
| PV | Không có manifest PV tĩnh | Kiểm tra PV được provision/bind thực tế; không giả định node/durability. |

Kiểm tra StorageClass và PVC sau khi tạo:

```powershell
kubectl --context "<MAIN_CONTEXT>" get storageclass local-path
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pvc
kubectl --context "<MAIN_CONTEXT>" get pv
```

`local-path` PVC không phải bản backup. Xóa PVC/namespace có thể làm mất
hoặc cô lập dữ liệu; không xóa PVC, PV, Secret hoặc namespace như một
thao tác sửa lỗi mặc định.

## Main VM

Thực hiện các lệnh Main chỉ với context Main. Cụm này chạy Mosquitto,
Kafka, MQTT Bridge, Storage Consumer và Dashboard.

### 1. Tạo namespace

Namespace manifest chỉ tạo namespace; cần áp dụng một lần trên cụm Main:

```powershell
kubectl --context "<MAIN_CONTEXT>" apply -f .\deployments\kubernetes\namespace.yaml
```

### 2. Triển khai nền tảng Kafka và cấu hình Mosquitto

Kafka manifest chứa Service, PVC `kafka-data` (5 GiB, `local-path`) và
StatefulSet một replica. Mosquitto ConfigMap/Services và PVC được khai
báo ở các file riêng:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\kafka\kafka.yaml
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\mosquitto\config-and-services.yaml
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\mosquitto\pvc.yaml
```

Xác minh PVC được bind và Kafka sẵn sàng trước khi phụ thuộc vào broker.
Không xóa hoặc tạo lại PVC để xử lý lỗi nếu chưa có kế hoạch khôi phục
dữ liệu được phê duyệt.

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status statefulset/kafka --timeout=180s
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pvc
```

### 3. Cung cấp Secret và triển khai Mosquitto

Trước Deployment Mosquitto, xác minh Secret `mosquitto-runtime` có đủ các
key được liệt kê ở trên. Deployment mount dữ liệu từ PVC
`mosquitto-data` (1 GiB, `local-path`) và sử dụng listener 1883 nội bộ
cùng listener TLS 8883. Services khai báo NodePort 31883 cho MQTT và
31884 cho MQTT TLS.

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\mosquitto\deployment.yaml
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/mosquitto
```

Trước khi cho Generator kết nối, người vận hành phải xác minh chứng thư,
CA, tài khoản/ACL và đường truyền TLS. Không đưa password hoặc certificate
private key vào repository.

### 4. Triển khai ứng dụng Main

Xác minh hai Secret `ghcr-credentials` và
`mqtt-bridge-credentials` đã có trong namespace `iot-streaming`.
Triển khai ba ứng dụng được CD quản lý:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\mqtt-bridge\deployment.yaml
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\storage-consumer\deployment.yaml
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\dashboard\deployment.yaml
```

Các image ứng dụng dùng GHCR, `imagePullPolicy: Always` và
`imagePullSecrets: ghcr-credentials`. MQTT Bridge gọi
`python -u mqtt_to_kafka.py`; cấu hình của nó sử dụng Mosquitto qua
`mosquitto:1883` và Kafka qua `kafka:9092`.

Kiểm tra rollout của các Deployment trên Main:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/mosquitto --timeout=180s
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/mqtt-bridge --timeout=180s
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/storage-consumer --timeout=180s
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/dashboard --timeout=180s
```

Dashboard Service khai báo NodePort `32006` và container port `8501`.
README hiện ghi Terraform NSG rule cho cổng `2006`; không suy ra rằng
NodePort `32006` đã được mở. Người vận hành cần xác minh NSG, firewall và
đường truy cập trước khi cung cấp endpoint cho người dùng.

## Spark VM

Thực hiện các lệnh Spark chỉ với context Spark. Không triển khai Spark
manifest trên Main VM.

1. Xác minh context Spark và tạo namespace riêng trên cụm Spark:

   ```powershell
   kubectl --context "<SPARK_CONTEXT>" apply -f .\deployments\kubernetes\namespace.yaml
   ```

2. Xác minh Secret `ghcr-credentials` trong namespace `iot-streaming`
   của cụm Spark và quyền truy cập Blob Storage bằng Managed Identity/RBAC.
   Các manifest không tạo Secret hoặc cấu hình liên kết pod identity.
3. Triển khai Spark Processor:

   ```powershell
   kubectl --context "<SPARK_CONTEXT>" -n iot-streaming apply -f .\deployments\kubernetes\spark\deployment.yaml
   kubectl --context "<SPARK_CONTEXT>" -n iot-streaming rollout status deployment/spark-processor
   ```

Manifest đặt request CPU `1000m`, bộ nhớ `2Gi`; limit CPU `3000m`,
bộ nhớ `10Gi`; `PROCESS_INTERVAL=10`. Spark Processor đọc `iot-raw` và
ghi `iot-processed`/`iot-anomalies`; xác minh quyền truy cập các container
trước khi triển khai.

## Kiểm tra sau triển khai

Chạy các lệnh chỉ sau khi xác nhận context đích:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get deployments,statefulsets,pods,services,pvc
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get events --sort-by=.lastTimestamp
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get deployments,pods,events
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get pvc
```

Kiểm tra rollout của từng Deployment và StatefulSet; xem logs nếu workload
chưa sẵn sàng. Kiểm tra `ghcr-credentials` theo tên/metadata, không dùng
lệnh in Secret. Kiểm tra từ Windows rằng Generator có thể tới endpoint TLS
sau khi người vận hành xác minh địa chỉ và network rule thực tế.

Để xem logs theo workload, dùng đúng context:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mosquitto -c mosquitto --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mosquitto -c prepare-runtime-config --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mqtt-bridge -c mqtt-bridge --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs statefulset/kafka -c kafka --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/storage-consumer -c storage-consumer --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/dashboard -c dashboard --tail=100
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming logs deployment/spark-processor -c spark-processor --tail=100
```

Logs và Events có thể chứa thông tin nội bộ; lọc/redact trước khi chia sẻ.
Không dùng `kubectl delete` hoặc `rollout undo` như bước chẩn đoán mặc
định; CD có cơ chế rollback riêng cho image của các Deployment được quản
lý.

## Ranh giới triển khai

- Không áp dụng cả thư mục `deployments/kubernetes` trên một VM.
- Không triển khai Generator lên K3s.
- Không đưa IoT Hub Bridge vào kiến trúc triển khai đang hoạt động.
- CD chỉ cập nhật MQTT Bridge, Storage Consumer, Dashboard trên Main hoặc
  Spark Processor trên Spark; nó không triển khai Kafka/Mosquitto.
- Docker Compose của Spark và Dashboard là phương án tham khảo riêng,
  không thay thế hai cụm K3s hiện tại.
- Không có trong repository thông tin xác nhận về context names, IP/host
  hiện tại, trạng thái resource runtime, việc mở cổng trên Azure hoặc
  trạng thái Secret. Xác minh trực tiếp qua quy trình vận hành được phép
  trước khi triển khai.
