# Vận hành và khắc phục sự cố

Hướng dẫn này hỗ trợ kiểm tra theo luồng dữ liệu đã khai báo trong
repository. Nó không xác nhận hệ thống đang chạy hoặc cung cấp địa chỉ
runtime. Trước mọi lệnh, xác nhận context Kubernetes và quyền thao tác.
Xem [kiến trúc](architecture.md), [triển khai Kubernetes](kubernetes-deployment.md)
và [CI/CD](ci-cd.md).

## Quy tắc an toàn

- Main VM và Spark VM là hai cụm K3s riêng. Luôn chỉ rõ context phù hợp;
  namespace `iot-streaming` phải được kiểm tra trên đúng cụm.
- Generator chỉ chạy trên máy Windows của người dùng; không khởi chạy
  hoặc triển khai Generator trên VM/K3s.
- Không in, chia sẻ hoặc ghi lại password, private key, certificate,
  GitHub Secret, nội dung Kubernetes Secret hay connection string thật.
- Không xóa PVC, blob state, summary, Secret hoặc Kubernetes resource
  trong quá trình chẩn đoán nếu chưa có phương án khôi phục được phê duyệt.
- Không giả định có HA, backup đã cấu hình hoặc exactly-once processing.

## Kiểm tra trạng thái cụm

Trước tiên liệt kê và xác nhận context; tên context không được quy định
trong repository:

```powershell
kubectl config get-contexts
kubectl --context "<MAIN_CONTEXT>" cluster-info
kubectl --context "<SPARK_CONTEXT>" cluster-info
kubectl --context "<MAIN_CONTEXT>" get namespace iot-streaming
kubectl --context "<SPARK_CONTEXT>" get namespace iot-streaming
```

Sau khi xác nhận đúng context, kiểm tra tài nguyên Main:

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get deployments,statefulsets,pods,services,pvc
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get events --sort-by=.lastTimestamp
kubectl --context "<MAIN_CONTEXT>" get storageclass local-path
kubectl --context "<MAIN_CONTEXT>" get pv
```

Và Spark:

```powershell
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get deployments,pods,services,pvc
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get events --sort-by=.lastTimestamp
kubectl --context "<SPARK_CONTEXT>" get storageclass local-path
kubectl --context "<SPARK_CONTEXT>" get pv
```

Các lệnh chỉ đọc trạng thái; không chạy trên cluster trong quá trình soạn
tài liệu. Nếu cần rollout, chỉ dùng quy trình được phê duyệt và kiểm tra
target trước khi thực hiện.

## Logs theo tầng

Lấy logs riêng theo context, namespace và workload. Tránh đưa log có thể
chứa thông tin nhạy cảm vào ticket hoặc kênh công khai.

```powershell
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mosquitto --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mqtt-bridge -c mqtt-bridge --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs statefulset/kafka -c kafka --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/storage-consumer -c storage-consumer --tail=100
kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/dashboard -c dashboard --tail=100
kubectl --context "<SPARK_CONTEXT>" -n iot-streaming logs deployment/spark-processor -c spark-processor --tail=100
```

Tên resource và cách xem logs được đối chiếu với manifest. Kiểm tra logs
cùng `describe`/events; không suy ra nguyên nhân chỉ từ trạng thái Pod.
Chỉ Kafka và Dashboard khai báo probes; Pod `Running`/rollout hoàn tất
của Mosquitto, MQTT Bridge, Storage Consumer hoặc Spark Processor không
chứng minh các dependency phía sau đang hoạt động.

## Kiểm tra end-to-end

Đi theo thứ tự để khoanh vùng tầng lỗi:

1. **Generator trên Windows:** xác minh process được khởi chạy bởi người
   vận hành, cấu hình đúng MQTT host/port/topic, TLS bật và CA path hợp
   lệ. Generator mặc định gửi theo chu kỳ 2 giây cho 100 sensor; các
   biến môi trường có thể thay đổi giá trị này.
2. **Mosquitto:** xác minh Pod, ConfigMap và Secret `mosquitto-runtime`;
   kiểm tra listener TLS, certificate, password file và ACL. Generator
   bên ngoài dùng endpoint TLS; MQTT Bridge trong cluster dùng
   `mosquitto:1883`.
3. **MQTT Bridge:** kiểm tra log kết nối MQTT và callback gửi Kafka.
   Xác minh `mqtt-bridge-credentials` tồn tại theo key mà manifest tham
   chiếu, và Kafka Service có thể được phân giải từ namespace.
4. **Kafka:** kiểm tra StatefulSet, PVC `kafka-data` và Pod readiness.
   Manifest khai báo một broker, ba partition, không phải cụm HA.
5. **Storage Consumer:** kiểm tra log đọc Kafka và upload. Consumer mặc
   định batch 250 bản ghi hoặc flush sau 5 giây. Nó upload blob trước khi
   commit offset; batch còn uncommitted có thể được đọc lại sau gián
   đoạn. Message JSON không hợp lệ được ghi log và có thể bị loại bỏ
   trước khi commit offset tương ứng.
6. **Azure Blob Storage:** xác minh URL account, quyền Managed Identity/
   RBAC trên đúng VM/workload và sự tồn tại/quyền truy cập các container.
   Source dùng `DefaultAzureCredential` khi không cấu hình connection
   string. Không thay bằng Storage Account Key.
7. **Spark Processor:** kiểm tra logs `[M4]`, quyền đọc `iot-raw`, quyền
   ghi `iot-processed` và `iot-anomalies`, cùng `PROCESS_INTERVAL=10`
   trên K3s. Processor polling các blob mới theo micro-batch.
8. **Dashboard:** kiểm tra Pod, readiness/liveness endpoint và log đọc
   `iot-processed/latest/summary.json`. Dashboard refresh mỗi 5 giây;
   nếu chưa có summary hoặc không đọc được Blob, giao diện báo đang chờ/
   cảnh báo thay vì khẳng định dữ liệu đã sẵn sàng.

## Kiểm tra Azure Blob Storage

Các lệnh sau dùng Azure CLI với Entra ID của người vận hành đã được cấp
quyền đọc; chúng không dùng Storage Account Key. Chúng kiểm tra quyền
của identity đang đăng nhập trên CLI, **không chứng minh** Managed
Identity của pod có cùng quyền.

```powershell
az storage container list --account-name stiotstreaming2026 --auth-mode login --query "[].name" --output tsv
az storage blob list --account-name stiotstreaming2026 --container-name iot-raw --prefix raw/ --auth-mode login --query "[].{name:name,lastModified:properties.lastModified}" --output table
az storage blob list --account-name stiotstreaming2026 --container-name iot-anomalies --auth-mode login --query "[].{name:name,lastModified:properties.lastModified}" --output table
az storage blob show --account-name stiotstreaming2026 --container-name iot-processed --name latest/summary.json --auth-mode login --query "properties.lastModified" --output tsv
```

Blob list rỗng có thể là bình thường khi chưa có input; `summary.json`
không tồn tại cho đến khi Spark ghi một batch. Không dùng lệnh xoá/reset
blob để “làm mới” pipeline.

## Troubleshooting theo triệu chứng

Với từng lỗi, trước hết xác nhận đúng Main/Spark context, namespace,
workload và thời điểm phát sinh. Các lệnh bên dưới chỉ đọc trạng thái
hoặc kiểm tra kết nối; không xóa tài nguyên. Trước khi chia sẻ output,
redact URL, account identifiers, certificate paths và thông tin nội bộ.

### 1. Generator không gửi dữ liệu (Windows)

- **Triệu chứng:** không có log `[M1] Publishing`, process thoát hoặc
  không thấy publish thành công.
- **Nguyên nhân có thể:** process chưa chạy, dependency chưa cài, host/
  port/topic sai, MQTT credentials thiếu một trong hai giá trị, hoặc
  Generator đang dùng giá trị local mặc định.
- **Kiểm tra:**

  ```powershell
  Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
    Where-Object { $_.CommandLine -match 'data_generator.py' } |
    Select-Object ProcessId
  $names = 'MQTT_HOST','MQTT_PORT','MQTT_TOPIC','MQTT_USE_TLS','MQTT_CA_CERT','MQTT_USERNAME','MQTT_PASSWORD'
  $names | ForEach-Object {
    [pscustomobject]@{ Name = $_; Present = [bool][Environment]::GetEnvironmentVariable($_) }
  }
  ```

  Không in giá trị username/password. Kiểm tra kết nối TCP tới port đã
  cấu hình (đây không phải TLS handshake):

  ```powershell
  Test-NetConnection -ComputerName $env:MQTT_HOST -Port ([int]$env:MQTT_PORT)
  ```

- **Khắc phục an toàn:** dùng đúng môi trường Windows, cài dependencies
  từ `services\generator\requirements.txt`, cấu hình biến môi trường
  trong môi trường được phê duyệt. Để kết nối từ ngoài cluster cần
  `MQTT_USE_TLS=true`, CA path hợp lệ và TLS endpoint đã được người vận
  hành xác minh. Đảm bảo chỉ có một Generator instance với client ID
  `iot-data-generator` trước khi khởi chạy:

  ```powershell
  python .\services\generator\data_generator.py
  ```

- **Xác nhận phục hồi:** log `[M1] Publishing ...` xuất hiện và các bước
  downstream ghi nhận message mới. Không chạy Generator trên VM/K3s.

`test_mqtt_tls.py` hiện chứa host và CA path cố định trong source; CI chỉ
compile file này, không chạy integration test. Không dùng nó như test
portable cho môi trường khác. Việc externalize cấu hình của script nằm
ngoài phạm vi tài liệu này.

### 2. MQTT/TLS connection failure

- **Triệu chứng:** Generator lặp `Waiting for MQTT broker`, TLS
  verification/connect exception, hoặc Mosquitto báo authentication/
  connection error.
- **Nguyên nhân có thể:** sai host/port, NodePort/firewall không tới
  được, thiếu/sai CA, hostname certificate không khớp endpoint, TLS
  tắt ở Generator, hoặc credential/ACL không khớp. Manifest khai báo
  TLS listener `8883`/NodePort `31884`; listener `1883` và NodePort
  `31883` không mã hóa.
- **Kiểm tra:**

  ```powershell
  Test-NetConnection -ComputerName $env:MQTT_HOST -Port ([int]$env:MQTT_PORT)
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get services mosquitto mosquitto-tls -o wide
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get endpoints mosquitto mosquitto-tls
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mosquitto -c mosquitto --tail=100
  ```

- **Khắc phục an toàn:** xác minh TLS port/CA/certificate chain, password
  file và ACL với người quản trị. Không chuyển sang MQTT không TLS để
  né lỗi và không in password/certificate private key.
- **Xác nhận phục hồi:** TCP reachability cùng TLS/credential handshake
  thành công, Mosquitto không còn ghi lỗi tương ứng và Generator tiếp tục
  phát log `[M1]`.

### 3. MQTT Bridge không chuyển dữ liệu vào Kafka

- **Triệu chứng:** Generator publish nhưng không có xác nhận Kafka từ
  Bridge; có `[M2] Waiting for MQTT`, `Message error` hoặc `Kafka delivery
  failed`.
- **Nguyên nhân có thể:** Mosquitto topic/ACL hoặc Bridge credentials
  sai; Service/DNS `mosquitto:1883` hoặc `kafka:9092` không sẵn sàng;
  Kafka producer lỗi.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get deployments,pods,services
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pods -l app=mqtt-bridge
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming describe deployment/mqtt-bridge
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/mqtt-bridge -c mqtt-bridge --tail=100
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get secret mqtt-bridge-credentials -o name
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get endpoints mosquitto kafka
  ```

- **Khắc phục an toàn:** kiểm tra key names `MQTT_BRIDGE_USERNAME` và
  `MQTT_BRIDGE_PASSWORD` trong Secret bằng quy trình an toàn; xác minh
  `iot/sensors/data`, ACL user `mqtt-bridge`, Kafka readiness và Service.
  Sửa Secret qua secret-management đã phê duyệt, không đưa giá trị vào
  command history/log. Không restart hay patch Deployment trước khi xác
  định nguyên nhân.
- **Xác nhận phục hồi:** log Bridge cho biết MQTT subscribed; log callback
  `[M2] Kafka topic=... partition=... offset=...` xuất hiện khi message
  được broker xác nhận.

### 4. Kafka không nhận hoặc không lưu message

- **Triệu chứng:** Bridge báo Kafka delivery error, broker Pod không
  Ready, Kafka PVC pending/mount error hoặc Storage Consumer không thấy
  record mới.
- **Nguyên nhân có thể:** StatefulSet/broker chưa sẵn sàng, `kafka-data`
  PVC chưa bind, node/storage issue hoặc Service không có endpoint.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get statefulset kafka
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status statefulset/kafka --timeout=30s
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pods -l app=kafka
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming describe statefulset/kafka
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pvc kafka-data
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get endpoints kafka
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs statefulset/kafka -c kafka --tail=100
  ```

- **Khắc phục an toàn:** xử lý PVC/node/Event theo storage runbook đã
  được phê duyệt; kiểm tra rằng broker Service có endpoint. Không xóa PVC,
  StatefulSet hoặc Kafka data để thử khôi phục.
- **Xác nhận phục hồi:** StatefulSet rollout hoàn tất, PVC `Bound`,
  broker endpoint hiện diện; Bridge log có delivery callback và Storage
  Consumer tiếp tục nhận record. Repository không cung cấp topic-inspection
  command; không đoán đường dẫn Kafka CLI trong container.

### 5. Storage Consumer không ghi Blob

- **Triệu chứng:** log `[M3] Waiting for Azure Blob Storage...`,
  `Upload failed`, `Kafka commit failed` kéo dài hoặc raw blob không
  xuất hiện.
- **Nguyên nhân có thể:** Blob endpoint/network/RBAC sai; Container không
  truy cập được; Kafka consumer chưa có record; upload/commit đang retry.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/storage-consumer -c storage-consumer --tail=150
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming describe deployment/storage-consumer
  az storage blob list --account-name stiotstreaming2026 --container-name iot-raw --prefix raw/ --auth-mode login --query "[].{name:name,lastModified:properties.lastModified}" --output table
  ```

- **Khắc phục an toàn:** xác minh `AZURE_STORAGE_ACCOUNT_URL`, Azure
  network và quyền Blob Data Contributor cho identity phù hợp. Consumer
  retry upload; offsets chỉ commit sau upload/verification. Không đổi
  sang account key/connection string và không xóa/commit offsets thủ công.
- **Xác nhận phục hồi:** log `[M3] Stored ... Kafka offsets committed`
  xuất hiện và có blob mới dưới prefix `raw/`. Azure CLI ở trên xác minh
  identity đang đăng nhập trên CLI, không thay thế kiểm tra quyền của pod.

### 6. Spark không xử lý dữ liệu

- **Triệu chứng:** không có log `[M4] Processed ...`, state/summary
  không cập nhật, hoặc có `[M4] Processing error`.
- **Nguyên nhân có thể:** Spark VM/context/pod chưa sẵn sàng; chưa có blob
  raw mới; Blob RBAC/network lỗi; dữ liệu không đạt schema/filter.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get deployments,pods
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming describe deployment/spark-processor
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming logs deployment/spark-processor -c spark-processor --tail=150
  az storage blob list --account-name stiotstreaming2026 --container-name iot-raw --prefix raw/ --auth-mode login --query "[].{name:name,lastModified:properties.lastModified}" --output table
  az storage blob show --account-name stiotstreaming2026 --container-name iot-processed --name latest/summary.json --auth-mode login --query "properties.lastModified" --output tsv
  ```

- **Phân biệt bình thường/lỗi:** `[M4] No new raw blobs; waiting for next
  cycle.` là bình thường nếu Generator đang dừng và Kafka/Storage Consumer
  đã hết backlog. Summary sẽ không mới hơn cho đến batch tiếp theo. Đây
  không tự nó chứng minh Spark lỗi.
- **Khắc phục an toàn:** nếu có raw mới nhưng processor lỗi, kiểm tra
  context Spark, Managed Identity/RBAC, `PROCESS_INTERVAL=10` và resource
  events. Kiểm tra dữ liệu/schema với pipeline owner; source lọc
  `device_id`, numeric temperature, humidity trong 0–100, vibration không
  âm và timestamp hợp lệ. Không xóa `state/spark_state.json` hoặc summary
  để ép reprocess.
- Nếu state/checkpoint đã tiến nhưng summary chưa được ghi, cập nhật Blob
  không atomic và repository không có runbook replay. Giữ nguyên state/raw
  blobs và escalation cho owner để quyết định phương án khôi phục.
- **Xác nhận phục hồi:** log `[M4] Processed ... updated
  azure://iot-processed/latest/summary.json` và thời điểm summary mới
  được cập nhật.

### 7. Dashboard không hiển thị dữ liệu mới

- **Triệu chứng:** Dashboard báo đang chờ, cảnh báo Blob read, hoặc dữ
  liệu hiển thị cũ.
- **Nguyên nhân có thể:** Spark chưa ghi summary mới; `PROCESSED_CONTAINER`
  hoặc account URL sai; Dashboard chưa Ready; identity/RBAC lỗi. Nếu Pod
  chạy nhưng endpoint không truy cập từ ngoài, NSG/firewall/NodePort có
  thể là nguyên nhân độc lập.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get deployments,pods,services
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming describe deployment/dashboard
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/dashboard -c dashboard --tail=100
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get endpoints dashboard
  az storage blob show --account-name stiotstreaming2026 --container-name iot-processed --name latest/summary.json --auth-mode login --query "properties.lastModified" --output tsv
  ```

- **Khắc phục an toàn:** phân biệt dữ liệu summary cũ với Service/Pod
  không sẵn sàng; xác minh role Blob read và network. Dashboard manifest
  dùng HTTP port `8501`, Service NodePort `32006`. Compose dùng host
  network port mặc định `2006`; không nhầm hai port và không giả định NSG
  đã mở `32006`.
- **Xác nhận phục hồi:** Dashboard endpoint/Pod Ready, log
  `blob_read_success` có `generated_at` mới, giao diện tự refresh mỗi
  5 giây. Khi kiểm tra NSG, đối chiếu manifest và cấu hình Azure thực tế.

### 8. `ImagePullBackOff` hoặc rollout thất bại

- **Triệu chứng:** Pod event báo pull denied/not found; CD báo input,
  preflight, template verification hoặc rollout lỗi.
- **Nguyên nhân có thể:** thiếu/sai `ghcr-credentials` trên cluster,
  package/tag chưa đọc được, sai context/namespace, Deployment/container
  không tồn tại hoặc rollout quá thời gian.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get pods
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get secret ghcr-credentials -o 'custom-columns=NAME:.metadata.name,TYPE:.type'
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming get events --sort-by=.lastTimestamp
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming rollout status deployment/mqtt-bridge --timeout=30s
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get pods
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming get events --sort-by=.lastTimestamp
  ```

- **Khắc phục an toàn:** xem GitHub Actions run để biết image validation,
  SSH/preflight, patch hay rollout thất bại; xác minh tag và Secret đúng
  cụm. CD tự thử rollback image cũ theo thứ tự ngược nếu deployment đã
  bắt đầu. Nếu log báo rollback incomplete, giữ nguyên resource và điều
  tra theo quy trình được duyệt; không chạy `delete pod`, `rollout undo`
  hoặc sửa Secret bằng giá trị dán trong terminal.
- **Xác nhận phục hồi:** CD kết thúc thành công hoặc rollback báo hoàn
  tất; Deployment rollout status hoàn tất và Pod events không còn pull/
  rollout error mới.

### 9. Azure authorization/RBAC failure

- **Triệu chứng:** Storage Consumer/Spark ghi lỗi authorization,
  `DefaultAzureCredential` không lấy token hoặc Dashboard báo Blob read
  failure.
- **Nguyên nhân có thể:** VM Managed Identity chưa được gán đúng role/
  scope, workload không thể tới identity endpoint, account URL/network
  sai hoặc container permission không đủ.
- **Kiểm tra:**

  ```powershell
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/storage-consumer -c storage-consumer --tail=100
  kubectl --context "<MAIN_CONTEXT>" -n iot-streaming logs deployment/dashboard -c dashboard --tail=100
  kubectl --context "<SPARK_CONTEXT>" -n iot-streaming logs deployment/spark-processor -c spark-processor --tail=100
  az storage container list --account-name stiotstreaming2026 --auth-mode login --query "[].name" --output tsv
  ```

- **Khắc phục an toàn:** yêu cầu Azure administrator xác minh role
  `Storage Blob Data Contributor` và scope cho đúng System-assigned
  Managed Identity; xác minh đường truy cập identity từ môi trường workload
  và Azure Storage network rules. Manifest không khai báo pod identity
  binding riêng. Không dùng account key, không cấp quyền rộng hơn mức cần
  và không chỉnh Terraform/Azure resources trong quy trình troubleshooting
  này.
- **Xác nhận phục hồi:** workload tự đọc/ghi Blob qua credential chain;
  consumer log `Stored ...`, Spark log `Processed ...` và Dashboard log
  `blob_read_success` xuất hiện. Azure CLI user login chỉ xác minh quyền
  của user CLI, không xác minh Managed Identity của VM/pod.

## Dữ liệu và giới hạn khôi phục

- Storage Consumer tạo blob JSONL dưới prefix `raw/` và commit Kafka
  offsets sau khi upload/kiểm chứng batch. Lỗi giữa upload và commit có
  thể dẫn tới xử lý lại; không coi đây là exactly-once.
- Spark lưu state ở `iot-processed/state/spark_state.json` và summary tại
  `iot-processed/latest/summary.json`. Nó ghi checkpoint sau khi xử lý
  batch, không xóa dữ liệu raw.
- Anomaly records được ghi trong `iot-anomalies` theo tên blob nguồn khi
  có bản ghi đạt ngưỡng.
- PVC Kafka và Mosquitto dùng `local-path`; repository không mô tả một
  quy trình backup/restore, retention, disaster recovery hoặc kiểm thử
  phục hồi đã được xác nhận. Xác minh và phê duyệt các quy trình đó trước
  khi thay đổi node, PVC hoặc state blob.

## Việc cần xác minh ngoài repository

Repository không cho biết trạng thái runtime hiện tại, tên context,
hostname/IP, GitHub Secrets đã cấu hình hay chưa, certificate/password
đang triển khai, tình trạng NSG/firewall, quyền truy cập thực tế của
Managed Identity từ pod, image tag hiện đang chạy, backup/retention hoặc
monitoring/alerting bên ngoài. Người vận hành phải xác minh các điều này
qua hệ thống/quy trình được cấp quyền trước khi xử lý production.
