# Nền tảng truyền dữ liệu IoT trên Azure

Nền tảng truyền dữ liệu IoT đầu cuối được xây dựng bằng **Microsoft
Azure, MQTT, Apache Kafka, PySpark, Docker, K3s và Terraform**.

Nền tảng mô phỏng các thiết bị cảm biến IoT, tiếp nhận dữ liệu đo lường
thông qua luồng truyền tin dựa trên MQTT, lưu trữ các sự kiện thô trong
Azure Blob Storage, xử lý dữ liệu bằng PySpark, phát hiện dữ liệu bất
thường và hiển thị thông tin giám sát thông qua dashboard Streamlit.

## 1. Tổng quan dự án

Hệ thống hiện có hai môi trường K3s riêng trên Azure: Main VM chạy pipeline
tiếp nhận dữ liệu và dashboard, Spark VM chạy processor. IoT Sensor
Generator chạy trên máy Windows của người dùng và gửi telemetry đến
Mosquitto qua MQTT TLS; Generator không chạy trên VM hoặc trong Kubernetes.

  -----------------------------------------------------------------------
  Thành phần                          Trách nhiệm
  ----------------------------------- -----------------------------------
  Main VM                             Chạy K3s, pipeline tiếp nhận dữ liệu
                                      IoT và dashboard trong namespace
                                      `iot-streaming`

  Spark VM                            Chạy K3s và Spark Processor trong
                                      namespace `iot-streaming`

  Azure Blob Storage                  Lưu trữ dữ liệu đo lường thô, bản
                                      tổng hợp đã xử lý và dữ liệu bất
                                      thường

  Terraform                           Khởi tạo và quản lý hạ tầng Azure

  Managed Identity                    Cung cấp cơ chế xác thực không cần
                                      mật khẩu đối với tài nguyên Azure
  -----------------------------------------------------------------------

### Các tính năng chính

-   Generator trên máy Windows mô phỏng cảm biến và gửi dữ liệu đo lường
    đến Mosquitto qua MQTT TLS.
-   MQTT cung cấp cơ chế truyền tin nhẹ giữa thiết bị và pipeline tiếp
    nhận dữ liệu.
-   Apache Kafka đệm và phân phối các sự kiện cảm biến đầu vào.
-   Một chương trình consumer viết bằng Python lưu dữ liệu đo lường thô
    vào Azure Blob Storage.
-   PySpark định kỳ xử lý dữ liệu mới khả dụng.
-   Cơ chế phát hiện bất thường xác định các giá trị đo vượt quá ngưỡng
    đã cấu hình.
-   Dashboard Streamlit hiển thị dữ liệu đã xử lý và thông tin giám sát.
-   Azure Managed Identity và RBAC cung cấp quyền truy cập Blob Storage
    mà không cần nhúng khóa Storage Account vào ứng dụng.

## 2. Kiến trúc hệ thống

``` mermaid
flowchart TB
    subgraph WINDOWS["Máy Windows của người dùng"]
        GEN["IoT Sensor Generator"]
    end

    subgraph MAIN["Main VM · K3s · namespace iot-streaming"]
        MQTT["Mosquitto MQTT Broker"]
        BRIDGE["MQTT-to-Kafka Bridge"]
        KAFKA[("Apache Kafka<br/>1 broker · 3 partitions")]
        CONSUMER["Kafka-to-Azure Storage Consumer"]
        DASH["Streamlit Dashboard"]

        MQTT -->|"Subscribe to telemetry"| BRIDGE
        BRIDGE -->|"Produce events"| KAFKA
        KAFKA -->|"Consume events"| CONSUMER
    end

    subgraph STORAGE["Azure Storage Account: stiotstreaming2026"]
        RAW[("iot-raw")]
        PROCESSED[("iot-processed")]
        ANOMALIES[("iot-anomalies")]
    end

    subgraph SPARK["Spark VM · K3s · namespace iot-streaming"]
        SPARK_APP["PySpark Processor"]
    end

    GEN -->|"MQTT TLS · NodePort 31884"| MQTT
    CONSUMER -->|"Write raw JSONL"| RAW
    RAW -->|"Poll and read new data"| SPARK_APP
    SPARK_APP -->|"Write summaries"| PROCESSED
    SPARK_APP -->|"Write anomaly records"| ANOMALIES

    PROCESSED --> DASH
```

### Luồng dữ liệu

1.  **Tạo dữ liệu:** Generator mô phỏng các thiết bị cảm biến và gửi dữ
    liệu đo lường qua MQTT.
2.  **Tiếp nhận thông điệp:** Mosquitto nhận thông điệp từ cảm biến.
    MQTT-to-Kafka Bridge chuyển tiếp các thông điệp này đến Kafka.
3.  **Đệm thông điệp:** Kafka lưu các sự kiện đầu vào trong topic
    `iot-sensor-data`.
4.  **Lưu trữ dữ liệu thô:** Storage consumer đọc các bản ghi Kafka và
    ghi các lô dữ liệu JSONL vào Blob container `iot-raw`.
5.  **Xử lý dữ liệu:** Spark processor định kỳ truy vấn dữ liệu thô và
    xử lý các bản ghi bằng PySpark.
6.  **Phát hiện bất thường:** Processor đánh giá các giá trị cảm biến
    dựa trên những ngưỡng đã cấu hình.
7.  **Trực quan hóa:** Dashboard Streamlit đọc các bản tổng hợp đã xử lý
    từ Blob container `iot-processed` và hiển thị thông tin giám sát.

**Mô hình xử lý:** Phiên bản triển khai này sử dụng cơ chế truy vấn định
kỳ (polling) và xử lý theo micro-batch. Đây không phải là một triển khai
Apache Spark Structured Streaming.

## 3. Kiến trúc hạ tầng

Hạ tầng Azure được phân tách thành hai máy ảo; cả hai đều chạy K3s, nhưng
là hai môi trường Kubernetes độc lập. Namespace `iot-streaming` phải được
tạo riêng trên mỗi cụm.

  -----------------------------------------------------------------------
  Thuộc tính              Main VM                 Spark VM
  ----------------------- ----------------------- -----------------------
  Hệ điều hành            Ubuntu 22.04            Ubuntu 22.04

  Kích thước VM           Standard_B2as_v2        Standard_B4as_v2

  vCPU                    2                       4

  Bộ nhớ                  8 GiB                   16 GiB

  Nền tảng container      K3s                     K3s

  Namespace               `iot-streaming`         `iot-streaming`

  Khối lượng công việc    Mosquitto, MQTT-to-     Spark Processor
  chính                   Kafka Bridge, Kafka,
                          Storage Consumer,
                          Streamlit Dashboard

  Xác thực                System-assigned Managed System-assigned Managed
                          Identity                Identity
  -----------------------------------------------------------------------

Cả hai VM được kết nối với cùng một Azure Virtual Network và sử dụng
mạng riêng để giao tiếp khi cần thiết.

### Phân bổ tài nguyên

Spark Processor trên môi trường Kubernetes hiện khai báo:

  Tài nguyên                 Request      Limit
  ------------------------- ------------ ------------
  CPU                       1 core       3 cores
  Bộ nhớ                    2 GiB        10 GiB

Manifest Kubernetes đặt `PROCESS_INTERVAL=10` giây. Docker Compose là
phương án triển khai thay thế/tham khảo, không phải cấu hình đang chạy
hiện tại. File Compose của Spark đặt giới hạn CPU 3.5 cores, bộ nhớ
12 GiB, dùng host network và mặc định `PROCESS_INTERVAL=15` giây.

File Compose của Dashboard cũng là phương án thay thế/tham khảo: dùng
host network, mặc định port `2006`, giới hạn CPU 1 core và bộ nhớ 1 GiB.
Trong manifest Kubernetes, Dashboard có limit CPU `500m`, bộ nhớ `1Gi`,
container port `8501` và Service NodePort `32006`.

### Azure Storage

Nền tảng sử dụng một Azure Storage Account với các Blob container sau:

Storage Account: `stiotstreaming2026`

  Container         Mục đích
  ----------------- ----------------------------------------------------
  `iot-raw`         Dữ liệu đo lường thô từ cảm biến ở định dạng JSONL
  `iot-processed`   Các bản tổng hợp đã xử lý và trạng thái cảm biến
  `iot-anomalies`   Các bản ghi bất thường được phát hiện

### Quản lý danh tính và quyền truy cập

Cả hai máy ảo đều sử dụng System-assigned Managed Identity.

Vai trò Azure được gán là `Storage Blob Data Contributor`, với phạm vi
áp dụng ở cấp Storage Account.

Storage Account đã tắt Shared Key Authorization. Các ứng dụng sử dụng
System-assigned Managed Identity, Microsoft Entra ID và RBAC thông qua
Azure Identity và `DefaultAzureCredential`. Ứng dụng không lưu hoặc sử
dụng Storage Account Key.

## 4. Công nghệ sử dụng

  Công nghệ            Mục đích
  -------------------- -----------------------------------------------------------
  Microsoft Azure      Hạ tầng đám mây
  Terraform            Hạ tầng dưới dạng mã (Infrastructure as Code)
  Ubuntu 22.04         Hệ điều hành máy ảo
  Docker               Đóng gói ứng dụng trong container
  K3s / Kubernetes     Điều phối container trên Main VM và Spark VM
  Docker Compose       Triển khai ứng dụng độc lập
  Python               Chương trình tạo dữ liệu cảm biến và các dịch vụ tích hợp
  Eclipse Mosquitto    MQTT message broker
  Apache Kafka         Đệm sự kiện và phân phối thông điệp
  PySpark              Xử lý dữ liệu theo micro-batch
  Azure Blob Storage   Lưu trữ đối tượng
  Azure Identity       Xác thực bằng Managed Identity
  Streamlit            Dashboard giám sát
  PowerShell           Tự động hóa quản lý hạ tầng cục bộ

## 5. Cấu trúc repository

``` text
azure-iot-streaming-infrastructure/
|
+-- README.md
+-- .env.example
+-- .gitignore
+-- .gitattributes
|
+-- .github/
|   +-- workflows/
|       +-- ci.yml
|       +-- cd.yml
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
|   +-- kubernetes/
|   |   +-- namespace.yaml
|   |   +-- kafka/
|   |   |   +-- kafka.yaml
|   |   +-- mosquitto/
|   |   |   +-- deployment.yaml
|   |   |   +-- config-and-services.yaml
|   |   |   +-- pvc.yaml
|   |   +-- mqtt-bridge/
|   |   |   +-- deployment.yaml
|   |   +-- storage-consumer/
|   |   |   +-- deployment.yaml
|   |   +-- spark/
|   |   |   +-- deployment.yaml
|   |   +-- dashboard/
|   |       +-- deployment.yaml
|   +-- docker-compose/
|       +-- dashboard-compose.yaml
|       +-- spark-compose.yaml
```

### Trách nhiệm của từng dịch vụ

  -----------------------------------------------------------------------
  Dịch vụ                             Trách nhiệm
  ----------------------------------- -----------------------------------
  `generator`                         Mô phỏng cảm biến IoT và gửi dữ
                                      liệu đo lường

  `mqtt-bridge`                       Chuyển tiếp thông điệp MQTT vào
                                      Kafka

  `storage-consumer`                  Tiêu thụ các bản ghi Kafka và ghi
                                      dữ liệu thô vào Blob Storage

  `spark-processor`                   Xử lý dữ liệu đo lường thô và phát
                                      hiện bất thường

  `dashboard`                         Trực quan hóa các bản tổng hợp đã
                                      xử lý và thông tin giám sát
  -----------------------------------------------------------------------

## 6. Cấu hình ứng dụng

Tệp `.env.example` mô tả các biến môi trường chính được ứng dụng sử
dụng.

Các tham số cấu hình quan trọng bao gồm:

  -----------------------------------------------------------------------
  Biến                                Mục đích
  ----------------------------------- -----------------------------------
  `MQTT_HOST`                         Hostname của MQTT broker

  `MQTT_PORT`                         Cổng MQTT broker

  `KAFKA_BOOTSTRAP`                   Địa chỉ Kafka bootstrap

  `KAFKA_TOPIC`                       Tên Kafka topic

  `RAW_CONTAINER`                     Container lưu dữ liệu đo lường thô

  `PROCESSED_CONTAINER`               Container lưu dữ liệu đã xử lý

  `ANOMALY_CONTAINER`                 Container lưu dữ liệu bất thường

  `PROCESS_INTERVAL`                  Khoảng thời gian giữa các lần Spark
                                      truy vấn dữ liệu

  `ACTIVE_WINDOW_MINUTES`             Cửa sổ xử lý

  `TEMPERATURE_ALERT_THRESHOLD`       Ngưỡng cảnh báo bất thường về nhiệt
                                      độ

  `VIBRATION_ALERT_THRESHOLD`         Ngưỡng cảnh báo bất thường về độ
                                      rung
  -----------------------------------------------------------------------

Cấu hình triển khai thực tế nên được cung cấp thông qua môi trường chạy
hoặc nền tảng triển khai. Không commit thông tin xác thực thực tế hoặc
các tệp `.env` dùng cho môi trường production.

`.env.example` dùng các giá trị mặc định cho môi trường local, gồm MQTT
`localhost:1883` và không bật TLS. Generator chạy trên Windows cần trỏ
đến địa chỉ Main VM có thể truy cập, dùng MQTT TLS với NodePort `31884`,
`MQTT_USE_TLS=true` và đường dẫn CA certificate qua `MQTT_CA_CERT`.
Thông tin MQTT username/password phải được cấp qua môi trường an toàn.

## 7. Cấu hình xử lý

Cấu hình hiện tại của bản demo sử dụng các giá trị sau:

  Tham số                                   Giá trị
  ----------------------------------- -------------
  Số lượng cảm biến mô phỏng                    100
  Chu kỳ gửi dữ liệu của cảm biến            2 giây
  Kích thước mỗi lô dữ liệu lưu trữ     250 bản ghi
  Chu kỳ flush dữ liệu lưu trữ               5 giây
  Chu kỳ Spark truy vấn dữ liệu Kubernetes   10 giây
  Chu kỳ Spark truy vấn dữ liệu Compose      15 giây (mặc định)
  Cửa sổ xử lý hoạt động                     5 phút
  Ngưỡng cảnh báo nhiệt độ                       40
  Ngưỡng cảnh báo độ rung                       1.0
  Chu kỳ làm mới dashboard                   5 giây

Các giá trị này có thể cấu hình và điều chỉnh tùy theo khối lượng công
việc cũng như tài nguyên VM hiện có.

## 8. GHCR images và Docker Compose

CI build và publish các image ứng dụng lên GitHub Container Registry
(GHCR) với hai tag: `latest` và `sha-<commit SHA>`. Các Kubernetes
Deployment hiện tham chiếu:

- MQTT bridge: `ghcr.io/hoangma404/iot-mqtt-bridge:latest`
- Storage Consumer: `ghcr.io/hoangma404/iot-storage-consumer:latest`
- Dashboard: `ghcr.io/hoangma404/iot-dashboard:latest`
- Spark Processor: `ghcr.io/hoangma404/iot-spark-processor:latest`

Các Deployment ứng dụng dùng `imagePullPolicy: Always` và Secret pull
image `ghcr-credentials`. CD workflow cho phép nhập tag GHCR; nên dùng
tag `sha-<commit SHA>` để xác định chính xác phiên bản. Workflow chỉ
chạy khi dispatch từ branch `main`.

Để build image GHCR tương ứng cục bộ từ thư mục gốc repository:

``` powershell
docker build -t ghcr.io/hoangma404/iot-mqtt-bridge:latest .\services\mqtt-bridge
docker build -t ghcr.io/hoangma404/iot-storage-consumer:latest .\services\storage-consumer
docker build -t ghcr.io/hoangma404/iot-dashboard:latest .\services\dashboard
docker build -t ghcr.io/hoangma404/iot-spark-processor:latest .\services\spark-processor
```

Các lệnh trên chỉ build local; CI là quy trình publish GHCR. Generator
chạy trên Windows, không có Kubernetes Deployment và không được triển
khai lên K3s. Kafka (`docker.io/apache/kafka:4.0.0`) và Mosquitto
(`docker.io/library/eclipse-mosquitto:2`) vẫn dùng image upstream với
`imagePullPolicy: IfNotPresent`.

Hai file Docker Compose là phương án thay thế/tham khảo, không phải cách
triển khai hiện tại. Chúng tiếp tục tham chiếu image local
`iot-spark-processor:1.0` cho Spark và `iot-dashboard:production` cho
Dashboard. Nếu dùng Compose, build image Dashboard bằng:

``` powershell
docker build -t iot-dashboard:production .\services\dashboard
```

Đối với Spark processor triển khai độc lập:

``` powershell
docker compose -f deployments/docker-compose/spark-compose.yaml config
```

Đối với dashboard triển khai độc lập:

``` powershell
docker compose -f deployments/docker-compose/dashboard-compose.yaml config
```

Các lệnh này dùng để kiểm tra tính hợp lệ của cấu hình Compose; chúng
không khởi chạy container.

## 9. Triển khai Kubernetes

Main VM và Spark VM là hai cụm K3s riêng biệt. Chọn/kết nối đúng
`kubectl` context và xác nhận nó trước mỗi thao tác. Tạo namespace
`iot-streaming` riêng trên từng cụm; không áp dụng toàn bộ thư mục
`deployments/kubernetes` lên một VM.

### Main VM

1. Chọn context của Main VM, xác nhận context, rồi tạo namespace:

   ``` powershell
   kubectl config current-context
   kubectl apply -f .\deployments\kubernetes\namespace.yaml
   ```

2. Trong cùng context Main VM, triển khai Kafka từ
   `kafka\kafka.yaml`. Tệp này khai báo Service, PVC và Kafka StatefulSet.
   Tiếp theo, triển khai `mosquitto\config-and-services.yaml` để tạo
   ConfigMap và Services, đồng thời tạo PVC Mosquitto:

   ``` powershell
   kubectl apply -f .\deployments\kubernetes\kafka\kafka.yaml
   kubectl apply -f .\deployments\kubernetes\mosquitto\config-and-services.yaml
   kubectl apply -f .\deployments\kubernetes\mosquitto\pvc.yaml
   ```

3. Trước khi triển khai Mosquitto, cần cung cấp Secret
   `mosquitto-runtime` với password file và chứng thư TLS. Secret này
   không được tạo trong repository; PVC `mosquitto-data` được khai báo
   trong `mosquitto\pvc.yaml`. Không đưa password hoặc private key vào
   repository.
4. Triển khai Mosquitto từ `mosquitto\deployment.yaml`. Sau khi MQTT và
   Kafka sẵn sàng, triển khai các Deployment MQTT bridge,
   Storage Consumer và Dashboard bằng các manifest tương ứng.
   `mqtt-bridge\deployment.yaml` cần Secret
   `mqtt-bridge-credentials` có các khóa username/password mà manifest
   tham chiếu. Các Deployment dùng GHCR cũng cần Secret
   `ghcr-credentials` trong namespace `iot-streaming`; secret này phải
   được cung cấp trước khi deploy. Lệnh trong MQTT bridge manifest là
   `python -u mqtt_to_kafka.py`, khớp với Dockerfile. Chỉ sau khi đã
   cung cấp prerequisite, áp dụng lần lượt:

   ``` powershell
   kubectl apply -f .\deployments\kubernetes\mosquitto\deployment.yaml
   kubectl apply -f .\deployments\kubernetes\mqtt-bridge\deployment.yaml
   kubectl apply -f .\deployments\kubernetes\storage-consumer\deployment.yaml
   kubectl apply -f .\deployments\kubernetes\dashboard\deployment.yaml
   ```

### Spark VM

1. Chuyển sang context Spark VM và xác nhận context.
2. Tạo namespace `iot-streaming` trên cụm Spark VM bằng
   `namespace.yaml`; cung cấp Secret `ghcr-credentials` trong namespace
   để K3s có thể pull image riêng tư:

   ``` powershell
   kubectl apply -f .\deployments\kubernetes\namespace.yaml
   ```

3. Triển khai riêng `spark\deployment.yaml`, dùng GHCR image và tag đang
   được khai báo trong manifest:

   ``` powershell
   kubectl apply -f .\deployments\kubernetes\spark\deployment.yaml
   ```

   Manifest đặt limit CPU 3 cores, bộ nhớ 10 GiB và
   `PROCESS_INTERVAL=10`.

Không chạy Generator trên VM/Kubernetes. Generator tiếp tục chạy trên
máy Windows của người dùng và kết nối Mosquitto qua MQTT TLS. Trình tự
trên phản ánh quan hệ namespace, cấu hình, Secret/PVC và các dịch vụ
được khai báo; cần xác nhận image, quyền Managed Identity/RBAC và các
prerequisite bên ngoài trước khi triển khai workload.

## 10. Quản lý hạ tầng bằng Terraform

Terraform quản lý lớp hạ tầng Azure, bao gồm:

-   Resource Group.
-   Virtual Network và subnet.
-   Network Security Group và các quy tắc bảo mật.
-   Network interface và địa chỉ IP công khai.
-   Main VM và Spark VM.
-   Storage Account và các Blob container.
-   Managed Identity và các phân quyền RBAC.

### Điều kiện tiên quyết

Cài đặt:

-   Terraform CLI.
-   Azure CLI.
-   Git.
-   PowerShell.

Bạn cũng cần có Azure subscription, quyền quản lý các tài nguyên cần
thiết và SSH public key.

### Khởi tạo và kiểm tra

``` powershell
az login

az account show --output table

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

Script `update-my-ip.ps1` cập nhật cấu hình IP máy khách được phép truy
cập và tạo một Terraform plan.

Chạy:

``` powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

.\update-my-ip.ps1
```

Script không tự động thực thi `terraform apply`. Hãy xem xét plan được
tạo ra trước khi apply.

### Các tệp Terraform

  Tệp              Trách nhiệm
  ---------------- -----------------------------------------------
  `main.tf`        Resource Group
  `versions.tf`    Các ràng buộc phiên bản Terraform và provider
  `providers.tf`   Cấu hình AzureRM provider
  `variables.tf`   Các biến đầu vào và quy tắc kiểm tra
  `network.tf`     Networking, NSG, IP công khai và NIC
  `compute.tf`     Máy ảo
  `storage.tf`     Storage Account và Blob container
  `access.tf`      Managed Identity và các phân quyền RBAC

## 11. Các lưu ý về bảo mật

Dự án áp dụng các biện pháp bảo mật sau:

-   Xác thực SSH sử dụng public key.
-   Quyền truy cập SSH được giới hạn bằng các quy tắc Network Security
    Group.
-   MQTT sử dụng cơ chế xác thực và quyền truy cập topic dựa trên ACL.
-   Truy cập MQTT từ bên ngoài sử dụng TLS.
-   Azure Managed Identity và RBAC được cấu hình để VM truy cập Blob
    Storage.
-   Azure RBAC kiểm soát quyền truy cập Storage.
-   Shared Key Authorization của Storage Account đã bị vô hiệu hóa.
-   Lưu lượng truy cập Storage sử dụng HTTPS.
-   Terraform state, các tệp biến và plan đã lưu được loại trừ khỏi Git.
-   Không được commit private key, certificate, password hoặc các tệp
    môi trường production.

**Quan trọng:** Cấu hình Mosquitto tham chiếu đến các tệp dùng khi chạy
như `passwordfile` và TLS certificate. Các tệp này phải được cung cấp an
toàn trên VM đích và được cố ý không đưa vào repository.

## 12. Quản lý chi phí

Có thể deallocate các máy ảo Azure khi nền tảng không được sử dụng.

Deallocate Main VM:

``` powershell
az vm deallocate `
  --resource-group <RESOURCE_GROUP> `
  --name <MAIN_VM_NAME>
```

Deallocate Spark VM:

``` powershell
az vm deallocate `
  --resource-group <RESOURCE_GROUP> `
  --name <SPARK_VM_NAME>
```

Khởi động lại các máy ảo khi cần:

``` powershell
az vm start `
  --resource-group <RESOURCE_GROUP> `
  --name <MAIN_VM_NAME>
```

``` powershell
az vm start `
  --resource-group <RESOURCE_GROUP> `
  --name <SPARK_VM_NAME>
```

Deallocate VM sẽ dừng chi phí tính toán của máy ảo, nhưng disk, storage,
public IP và các tài nguyên liên quan khác vẫn có thể tiếp tục phát sinh
chi phí.

Luôn kiểm tra thông tin chi phí và mức sử dụng thực tế trên Azure.

## 13. Phạm vi dự án và trạng thái triển khai

Repository hiện chứa:

-   Cấu hình hạ tầng Terraform.
-   Năm dịch vụ ứng dụng cùng Dockerfile tương ứng.
-   Cấu hình Mosquitto broker và các quy tắc ACL.
-   Kubernetes manifests cho namespace, Kafka, Mosquitto, MQTT bridge,
    Storage Consumer, Spark Processor và Dashboard.
-   Cấu hình Docker Compose cho Spark processor và dashboard.
-   Các tệp ví dụ biến môi trường và các quy tắc loại trừ nhằm bảo vệ dữ
    liệu trong Git.

Kiến trúc hiện tại đặt Generator trên máy Windows của người dùng; Main
VM chạy K3s với Mosquitto, MQTT-to-Kafka Bridge, Kafka single broker
với 3 partitions, Storage Consumer và Streamlit Dashboard trong
namespace `iot-streaming`. Spark VM chạy K3s riêng và Spark Processor
trong namespace cùng tên. Azure Storage Account
`stiotstreaming2026` dùng các container `iot-raw`, `iot-processed` và
`iot-anomalies`; Shared Key Authorization bị tắt, các workload truy cập
qua System-assigned Managed Identity, Microsoft Entra ID và RBAC.

Các manifest Kubernetes hiện được quản lý trong repository. PVC
`mosquitto-data` có manifest riêng; các Secret runtime
(`mosquitto-runtime`, `mqtt-bridge-credentials` và
`ghcr-credentials`) cần được cung cấp an toàn ngoài repository. Docker
Compose cho Spark và Dashboard vẫn được giữ như phương án thay
thế/tham khảo, không mô tả triển khai hiện tại.

------------------------------------------------------------------------

**Dự án:** Nền tảng truyền dữ liệu IoT trên Azure\
**Nhà cung cấp đám mây:** Microsoft Azure\
**Hạ tầng dưới dạng mã:** Terraform\
**Môi trường chạy hiện tại:** K3s trên Main VM và Spark VM\
**Phương án thay thế/tham khảo:** Docker Compose\
**Xử lý dữ liệu:** Apache Kafka và PySpark
