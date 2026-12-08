# CI và CD

Tài liệu mô tả các workflow hiện có trong
[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) và
[`.github/workflows/cd.yml`](../.github/workflows/cd.yml). CI/CD không
thực hiện `terraform apply`. Xem thêm [hướng dẫn triển khai Kubernetes](kubernetes-deployment.md)
và [vận hành](operations.md).

## CI

Workflow CI chạy khi push lên `main`, pull request hướng vào `main`, hoặc
được kích hoạt thủ công bằng `workflow_dispatch`.

| Job | Việc workflow thực hiện |
|---|---|
| Terraform Validation | `terraform fmt -check -recursive`, `terraform init -backend=false -input=false`, `terraform validate -no-color`. Không apply. |
| Python Checks | Với năm service, compile source, cài requirements và chạy `py_compile` trên `test_mqtt_tls.py`. CI chỉ kiểm tra syntax file test đó, không thực hiện MQTT integration test. |
| Docker Build and Publish | Build Docker context của năm service và khai báo tags `latest` cùng `sha-<commit SHA>`; chỉ push khi điều kiện main-push đúng. |

Docker login và publish chỉ xảy ra với sự kiện push trên `main`.
Pull request và chạy thủ công vẫn có thể build image, nhưng không push
image lên GHCR. CI không triển khai Kubernetes. Terraform files liên quan
IoT Hub legacy vẫn nằm trong repository nên nằm trong phạm vi kiểm tra
Terraform; điều đó không đưa IoT Hub vào kiến trúc đang hoạt động.

### Image được build/publish

| Service | Image repository | Deploy bởi CD? |
|---|---|---|
| Dashboard | `ghcr.io/hoangma404/iot-dashboard` | Có, target Main. |
| Generator | `ghcr.io/hoangma404/iot-generator` | Không; chạy trên Windows, không có Kubernetes Deployment. |
| MQTT Bridge | `ghcr.io/hoangma404/iot-mqtt-bridge` | Có, target Main. |
| Spark Processor | `ghcr.io/hoangma404/iot-spark-processor` | Có, target Spark. |
| Storage Consumer | `ghcr.io/hoangma404/iot-storage-consumer` | Có, target Main. |

CI có thể build PR và manual run mà không publish. Push lên `main` mới
publish các image cho cả năm service với `latest` và SHA tag.
`latest` là tag có thể thay đổi. Workflow CD phải được chạy riêng để
deploy; publish thành công không đồng nghĩa image đã được triển khai.
Kafka (`docker.io/apache/kafka:4.0.0`) và Mosquitto
(`docker.io/library/eclipse-mosquitto:2`) dùng image upstream và không
nằm trong ma trận build/publish hoặc CD. IoT Hub Bridge cũng không được
CI build hoặc CD deploy.

## CD thủ công

CD chỉ có trigger `workflow_dispatch`; job deploy có điều kiện chạy từ
`refs/heads/main`. Người chạy chọn một trong hai target và nhập một tag
image:

| Target | Cụm/VM đích | Deployment được cập nhật |
|---|---|---|
| `main` | Main VM | `mqtt-bridge`, `storage-consumer`, `dashboard` |
| `spark` | Spark VM | `spark-processor` |

Workflow dùng các image GHCR:

- `ghcr.io/hoangma404/iot-mqtt-bridge`
- `ghcr.io/hoangma404/iot-storage-consumer`
- `ghcr.io/hoangma404/iot-dashboard`
- `ghcr.io/hoangma404/iot-spark-processor`

Tag phải đáp ứng cú pháp được script kiểm tra. Tag dạng
`sha-<40 ký tự hex commit SHA>` được khuyến nghị để xác định phiên bản;
tag khác vẫn có thể chạy nhưng workflow đưa ra cảnh báo. Tag bị từ chối
nếu không khớp `^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`; SHA tag khuyến
nghị được kiểm tra theo `^sha-[[:xdigit:]]{40}$`. Trước SSH, runner
đăng nhập GHCR bằng `github.token` và kiểm tra khả năng đọc từng
image/tag bằng `docker manifest inspect`. CI/CD không cung cấp cam kết
rằng một tag tồn tại lâu dài.

### GitHub Actions Secrets và quyền cần chuẩn bị

Workflow đọc các GitHub Actions Secrets sau; repository không chứng minh
chúng đã được cấu hình:

| Secret | Dùng cho |
|---|---|
| `MAIN_VM_HOST` | Host được chọn khi target là `main`. |
| `SPARK_VM_HOST` | Host được chọn khi target là `spark`. |
| `DEPLOY_SSH_USER` | Tài khoản SSH triển khai. |
| `DEPLOY_SSH_PRIVATE_KEY` | Private key SSH được nạp vào SSH agent của runner. |
| `SSH_KNOWN_HOSTS` | Host key đã pin cho host đích. |

Workflow dùng `github.token` để xác thực runner với GHCR, với quyền
packages read được khai báo trong workflow. Không ghi credentials vào
repository hoặc tài liệu; không in giá trị secrets ra log.

`ghcr-credentials` trong Kubernetes là một credential độc lập với
`github.token`: Secret phải được cấp sẵn trên từng cluster/namespace.
CD chỉ xác minh Secret tồn tại; kiểm tra Pod events để biết image pull
thực tế có thành công không.

### Preflight và cập nhật Deployment

Trước khi thay đổi, workflow:

1. Xác thực target và image tag, kiểm tra tag image tồn tại/đọc được trên
   GHCR.
2. Kiểm tra các SSH secrets cần cho target và host key đã pin.
3. Kiểm tra SSH connectivity đến VM đã chọn.
4. Trên VM, kiểm tra namespace `iot-streaming`, Secret
   `ghcr-credentials`, Deployment cần thiết, container name và image hiện
   tại. Các lệnh Kubernetes từ xa được gọi qua `sudo -n k3s kubectl`.
5. Lưu image hiện tại của tất cả Deployment mục tiêu trước khi sửa.

Mỗi Deployment được cập nhật bằng một strategic merge patch cho image,
`imagePullPolicy: Always` và `imagePullSecrets: ghcr-credentials`.
MQTT Bridge được đặt thêm command
`["python", "-u", "mqtt_to_kafka.py"]`; các Deployment khác không bị đổi
command. Strategic merge patch bảo toàn các trường Pod template khác;
Deployment controller tạo ReplicaSet/Pod thay thế trong rollout như hệ
quả của thay đổi template. Script kiểm tra lại container name, image,
pull policy và pull Secret, rồi chờ rollout tối đa 180 giây cho từng
Deployment.
Rollout thành công chỉ xác nhận điều kiện của Kubernetes Deployment;
nó không kiểm tra MQTT/Kafka/Blob end-to-end. Manifest không khai báo
probes cho Mosquitto, MQTT Bridge, Storage Consumer hoặc Spark Processor.

Nếu một bước deploy thất bại sau khi bắt đầu thay đổi, workflow phục hồi
image cũ theo thứ tự ngược lại, giữ `imagePullPolicy: Always` và
`ghcr-credentials`, rồi xác minh template và rollout rollback. Với MQTT
Bridge command chính xác vẫn được giữ. Lỗi khôi phục được báo rõ trong
log; rollback không xóa image, Secret hoặc tài nguyên Kubernetes.

## Những gì CD không làm

- Không deploy tự động khi push hoặc pull request.
- Không deploy nếu workflow được dispatch từ branch khác `main`.
- Không cập nhật Kafka, Mosquitto, Generator hoặc IoT Hub Bridge.
- Không deploy Terraform hoặc chạy `terraform apply`. CD không chạy
  `kubectl apply`, không tạo/xóa Kubernetes resources trực tiếp; rollout
  của Deployment sẽ thay Pod/ReplicaSet theo cơ chế Kubernetes.

## Điều kiện cần người vận hành xác minh

Trước khi bật hoặc chạy CD, cần xác minh:

- GitHub Actions Secrets ở trên đã được thiết lập an toàn và đúng môi
  trường; host key khớp với VM.
- VM đích đã chạy K3s, tài khoản SSH có thể chạy `sudo -n k3s kubectl`,
  namespace và Deployment được CD quản lý tồn tại.
- `ghcr-credentials` tồn tại trong `iot-streaming` của đúng cụm và có
  thể pull private packages.
- Các image/tag cần thiết đã publish và có thể đọc bằng runner.
- CI job, quyền GitHub token/packages và branch protection phù hợp chính
  sách repository.

Repository không xác nhận trạng thái hiện tại của GitHub Secrets, branch
protection, SSH connectivity, host keys, K3s, quyền sudo hoặc các
Deployment trên VM. Terraform apply là quy trình riêng, cần review plan
và phê duyệt trước khi chạy.

## Đọc kết quả workflow

Trong GitHub Actions, chọn workflow run → job `Terraform Validation`,
`Python Checks`, `Docker Build and Publish` hoặc `Deploy <target>`.
Thông báo bước deploy được thiết kế để phân biệt các nhóm lỗi:

| Giai đoạn | Dấu hiệu thường gặp trong log | Kiểm tra tiếp theo |
|---|---|---|
| CI Terraform | format/init/validate thất bại | Đọc lỗi Terraform; CI không apply. |
| CI Python | compile hoặc cài requirements thất bại | Xác định service matrix tương ứng. |
| CI Docker/GHCR | build thất bại hoặc push permission denied | Xác minh Dockerfile/context, GitHub package permission và chỉ push từ main mới có publish. |
| CD input/GHCR | tag invalid hoặc image không available/readable | Chọn tag hợp lệ đã publish; workflow khuyến nghị SHA tag. |
| CD secrets/SSH | thiếu secret, host key chưa pin, SSH connectivity thất bại | Xác minh đúng GitHub Secrets và host key theo quy trình được duyệt; không in credential để debug. |
| CD remote preflight | thiếu namespace/Secret/Deployment hoặc container/image không khớp | Kiểm tra đúng target cluster, namespace `iot-streaming` và tài nguyên hiện có trước khi chạy lại. |
| CD patch/rollout | template check hoặc rollout timeout | Đọc thông báo rollback; nếu rollback incomplete, kiểm tra trạng thái cluster theo [runbook](operations.md) trước khi thao tác tiếp. |

Không dán log chứa token, private key, password hoặc Secret ra kênh chia
sẻ. Terraform plan/apply và khởi tạo các tài nguyên nền tảng là quy trình
riêng ngoài CI/CD.
