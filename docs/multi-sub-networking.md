# Triển khai hạ tầng 4 Subscription, nối mạng và cụm K3s 7 node

Tài liệu này hướng dẫn các bước kiểm tra 4 tài khoản Azure for Students, tạo hạ tầng bằng Terraform, nối mạng giữa 4 VNet và dựng cụm K3s 7 node thống nhất.

## 1. Kiểm tra 4 tài khoản trước khi triển khai

Mỗi thành viên đăng nhập vào tài khoản Azure for Students của mình và chạy script kiểm tra:

```powershell
az login
.\scripts\check-student-subs.ps1
```

Script in ra `SubscriptionId`, `TenantId`, danh sách region được phép theo Azure Policy và trạng thái của `Standard_D2as_v5`, `Standard_B2as_v2` tại `malaysiawest`, `indonesiacentral`, `eastasia`.

Cả 4 tài khoản phải triển khai trên cùng một region. Chọn `malaysiawest` nếu cả 4 tài khoản đều có sẵn SKU `Standard_D2as_v5` hoặc `Standard_B2as_v2`; nếu có tài khoản báo `RESTRICTED` hoặc `NOT_FOUND`, chuyển cả 4 tài khoản sang `eastasia`.

## 2. Quy hoạch IP và tài nguyên

| Subscription | Stack Terraform | VNet CIDR | Subnet CIDR | VM triển khai | Data Disk | Public IP |
|---|---|---|---|---|---|---|
| Sub 1 (Lân) | `infra/stacks/sub1-edge-lakehouse` | `10.10.0.0/16` | `10.10.1.0/24` | `vm-edge`, `vm-loadgen` + ADLS Gen2 | Không | 1 Static IP trên `vm-edge` |
| Sub 2 (Hoàng) | `infra/stacks/sub2-kafka-ab` | `10.20.0.0/16` | `10.20.1.0/24` | `vm-kafka-1`, `vm-kafka-2` | 2 x 64 GB SSD E6 | Không |
| Sub 3 (Hải) | `infra/stacks/sub3-kafka-c-spark-1` | `10.30.0.0/16` | `10.30.1.0/24` | `vm-kafka-3`, `vm-spark-1` | 1 x 64 GB SSD E6 | Không |
| Sub 4 (Tuyền) | `infra/stacks/sub4-spark-23` | `10.40.0.0/16` | `10.40.1.0/24` | `vm-spark-2`, `vm-spark-3` | Không | Không |

Cụm K3s sử dụng Pod CIDR `10.244.0.0/16` và Service CIDR `10.245.0.0/16`. Toàn bộ 8 VM đều gắn lịch Auto-Shutdown lúc 23:00 (`SE Asia Standard Time`).

## 3. Chạy Terraform tạo hạ tầng trên 4 Subscription

Trên từng thư mục stack trong `infra/stacks/sub1..sub4`, sao chép `terraform.tfvars.example` thành `terraform.tfvars`, điền `subscription_id`, `location` đã chốt và đường dẫn SSH public key chung của nhóm. File `terraform.tfvars` đã nằm trong `.gitignore`.

```powershell
# Ví dụ chạy cho Sub 1 (chạy tương tự cho sub2, sub3, sub4)
cd infra/stacks/sub1-edge-lakehouse
Copy-Item terraform.tfvars.example terraform.tfvars
# Sửa terraform.tfvars với giá trị thật
terraform init
terraform plan
terraform apply
```

Lưu lại output `vnet_id`, `vnet_name`, `resource_group_name`, `vm_edge_public_ip` và private IP của các VM sau khi apply xong cả 4 stack.

## 4. Nối mạng giữa 4 VNet

### Phương án 1: Azure VNet Peering Full-Mesh (ưu tiên)

Nếu cả 4 tài khoản nằm cùng Microsoft Entra Tenant hoặc tài khoản điều phối đã có quyền `Network Contributor` trên 4 VNet, điền output từ Bước 3 vào `infra/stacks/network-peering/terraform.tfvars` rồi chạy:

```powershell
cd infra/stacks/network-peering
Copy-Item terraform.tfvars.example terraform.tfvars
terraform init
terraform apply
```

Stack này tạo 6 cặp peering hai chiều nối trực tiếp giữa Sub 1, Sub 2, Sub 3 và Sub 4.

### Phương án 2: WireGuard Mesh dự phòng (0 USD)

Nếu Tenant khóa quyền Cross-Tenant Peering và không xử lý được trong 30 phút, chuyển sang WireGuard chạy trực tiếp trên Ubuntu để tránh mua Azure VPN Gateway.

1. Bật `enable_wireguard_port = true` trong `terraform.tfvars` của các stack để NSG mở UDP `51820`.
2. Trên từng VM, chạy `sudo bash deployments/k3s/wireguard-fallback/setup-wg-mesh.sh` để sinh cặp khóa.
3. Tạo `/etc/wireguard/wg0.conf` theo mẫu `deployments/k3s/wireguard-fallback/wg0.conf.example` (dải overlay `10.99.0.0/24`) rồi bật dịch vụ bằng `sudo systemctl enable --now wg-quick@wg0`.
4. Khi cài K3s ở Bước 5, truyền IP overlay (`10.99.0.x`) vào tham số `--node-ip` và `--server-ip`.

## 5. Dựng cụm K3s 7 node và tạo K8s Secret

### Truy cập SSH vào các VM không có Public IP

Dùng `vm-edge` làm SSH Jump Host:

```bash
ssh azureuser@<EDGE_PUBLIC_IP>
# Từ máy local nhảy thẳng vào vm-kafka-1:
ssh -J azureuser@<EDGE_PUBLIC_IP> azureuser@<VM_KAFKA_1_PRIVATE_IP>
```

### Cài K3s Server trên `vm-edge`

```bash
sudo bash deployments/k3s/install-server.sh --node-ip <EDGE_PRIVATE_IP> --tls-san <EDGE_PUBLIC_IP>
```

Script in ra `NODE_TOKEN` và câu lệnh join sẵn cho hai nhóm node.

### Join 6 VM Worker vào cụm

Trên `vm-kafka-1`, `vm-kafka-2`, `vm-kafka-3` (script tự format XFS cho Data Disk 64 GB ở LUN 0, mount tại `/mnt/kafka-data` và gắn label/taint `workload=kafka`):

```bash
sudo bash deployments/k3s/install-agent.sh --role kafka --server-ip <EDGE_PRIVATE_IP> --token '<NODE_TOKEN>'
```

Trên `vm-spark-1`, `vm-spark-2`, `vm-spark-3` (tự gắn label/taint `workload=spark`):

```bash
sudo bash deployments/k3s/install-agent.sh --role spark --server-ip <EDGE_PRIVATE_IP> --token '<NODE_TOKEN>'
```

Kiểm tra lại trên `vm-edge`:

```bash
kubectl get nodes --show-labels
kubectl apply -f deployments/kubernetes/base/namespace.yaml
kubectl apply -f deployments/kubernetes/base/kafka-local-storageclass.yaml
```

### Tạo Secret ADLS Gen2 và GHCR

Tạo Service Principal ở Sub 1 có quyền `Storage Blob Data Contributor` trên Storage Account ADLS Gen2:

```powershell
az ad sp create-for-rbac --name "sp-iot-lakehouse" `
  --role "Storage Blob Data Contributor" `
  --scopes "/subscriptions/<SUB1_ID>/resourceGroups/rg-iot-sub1-edge/providers/Microsoft.Storage/storageAccounts/<STORAGE_ACCOUNT_NAME>"
```

Nếu Tenant khóa tạo App Registration, tạo SAS Token (hạn 30 ngày) trên Portal rồi dùng Option B trong `deployments/kubernetes/base/secrets-template.yaml`. Nạp `adls-credentials` và `ghcr-credentials` trực tiếp bằng `kubectl create secret` trên `vm-edge`.

## 6. Bật tắt cụm và cập nhật IP hàng ngày

Sao chép `scripts/cluster-nodes.example.json` thành `scripts/cluster-nodes.json` và điền 4 Subscription ID thật.

```powershell
# Kiểm tra trạng thái cả 8 VM
.\scripts\cluster-power.ps1 -Action status

# Bật cụm khi bắt đầu làm việc
.\scripts\cluster-power.ps1 -Action start

# Tắt và giải phóng compute (ngừng tính tiền VM) khi nghỉ
.\scripts\cluster-power.ps1 -Action stop

# Cập nhật IP public mới cho vm-edge-nsg khi đổi mạng
.\scripts\update-my-ip.ps1 -SubscriptionId "<SUB1_ID>"
```
