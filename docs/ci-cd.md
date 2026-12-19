# Quy trình CI/CD với GitHub Actions

Repository cấu hình hai workflow trong `.github/workflows/` là `ci.yml` (tự động) và `cd.yml` (kích hoạt thủ công).

## 1. Continuous Integration (`.github/workflows/ci.yml`)

Workflow CI chạy khi có `push` hoặc `pull_request` vào nhánh `main` (hoặc chạy tay qua `workflow_dispatch`) và gồm 3 job chạy song song:

1. `terraform`:
   * Chạy `terraform fmt -check -recursive infra`.
   * Duyệt qua `infra/legacy` và từng thư mục trong `infra/stacks/*` có tệp `.tf` để chạy `terraform init -backend=false -input=false` và `terraform validate -no-color`.
   * CI không chạy `terraform apply`; mọi thay đổi hạ tầng Azure đều được rà soát `terraform plan` và áp dụng thủ công.
2. `python`:
   * Kiểm tra cú pháp `scripts/test_mqtt_tls.py`.
   * Chạy `python -m compileall -q` và cài đặt thử `requirements.txt` trong môi trường ảo cho 4 service đang hoạt động: `dashboard`, `generator`, `mqtt-bridge`, `spark-processor`.
3. `docker`:
   * Build Docker image bằng `docker/build-push-action@v6` cho 4 service (`iot-dashboard`, `iot-generator`, `iot-mqtt-bridge`, `iot-spark-processor`).
   * Khi chạy trên Pull Request, workflow chỉ kiểm tra build (không push). Khi push lên nhánh `main`, ảnh được đẩy lên GitHub Container Registry (`ghcr.io/hoangma404/<image>`) với hai tag `latest` và `sha-<40-character-commit-sha>`.

## 2. Continuous Deployment (`.github/workflows/cd.yml`)

Workflow CD chỉ chạy thủ công (`workflow_dispatch`) từ nhánh `main` để kiểm soát thời điểm cập nhật workload:

* Kiểm tra sự tồn tại của image tag trên GHCR bằng `docker manifest inspect` trước khi kết nối SSH.
* Xác thực SSH qua `DEPLOY_SSH_PRIVATE_KEY` và `SSH_KNOWN_HOSTS` (pin host key) tới máy chủ mục tiêu.
* Cập nhật Deployment bằng `kubectl patch` theo image tag đã chọn, chờ `kubectl rollout status` và tự động rollback về image cũ nếu rollout thất bại.
* Các thành phần nền như Terraform hạ tầng, Strimzi Kafka và EMQX không được cập nhật tự động qua CD để tránh gián đoạn đột ngột.

## 3. Lưu ý triển khai thực tế trên cụm K3s 7 node

Vì cụm hiện tại đã gộp thành một cụm K3s duy nhất với Control Plane tại `vm-edge`, toàn bộ lệnh `kubectl apply` hoặc `kubectl rollout restart` cho `mqtt-bridge`, `spark-driver`, `dashboard` đều có thể thực hiện tập trung trên `vm-edge` sau khi CI hoàn tất build image mới lên GHCR.
