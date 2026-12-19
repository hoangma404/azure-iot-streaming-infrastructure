# Vận hành và khắc phục sự cố

Tài liệu này tổng hợp các thao tác vận hành thường ngày và xử lý sự cố cho cụm K3s 7 node, Kafka 3 node, Spark 3 node và ADLS Gen2 Lakehouse (`stiotlakehouse2026lan`).

## 1. Bật, tắt cụm và cập nhật IP truy cập

Toàn bộ 8 máy ảo gắn lịch Auto-Shutdown lúc 23:00 (`SE Asia Standard Time`). Khi cần bật hoặc tắt chủ động (giải phóng compute bằng `deallocate` để ngừng tính phí VM), dùng script `scripts/cluster-power.ps1`:

```powershell
# Kiểm tra trạng thái 8 VM trên 4 Subscription
.\scripts\cluster-power.ps1 -Action status

# Bật toàn cụm
.\scripts\cluster-power.ps1 -Action start

# Tắt và giải phóng compute khi nghỉ
.\scripts\cluster-power.ps1 -Action stop
```

Khi địa chỉ IP public của máy cá nhân thay đổi và không SSH được vào `vm-edge` hoặc không mở được Dashboard (cổng `32006`), cập nhật rule `Allow-Team-Public-TCP` trên `vm-edge-nsg`:

```powershell
.\scripts\update-my-ip.ps1 -SubscriptionId "<SUB1_ID>" -ExtraCidrs @("<IP_2>/32", "<IP_3>/32")
```

Sau khi bật lại các VM, dịch vụ systemd `k3s` (trên `vm-edge`) và `k3s-agent` (trên 6 worker) tự khởi động, ổ đĩa `/mnt/kafka-data` tự mount qua `/etc/fstab` và các pod tự khôi phục trong khoảng 1 đến 2 phút.

## 2. Kiểm tra sức khỏe cụm hàng ngày

```bash
# Kiểm tra 7 node K3s và trạng thái tất cả pod
kubectl get nodes -o wide
kubectl -n iot-streaming get pods -o wide

# Kiểm tra cụm Kafka 3 node và topic 12 partitions
kubectl -n iot-streaming get kafka,kafkatopic

# Xem log nhanh các thành phần chính
kubectl -n iot-streaming logs -l app=mqtt-bridge --tail=30
kubectl -n iot-streaming logs deployment/spark-driver --tail=50
kubectl -n iot-streaming logs deployment/dashboard --tail=30
```

Truy cập giao diện giám sát:
* Dashboard Streamlit: `http://<VM_EDGE_PUBLIC_IP>:32006`
* Kafbat UI và Spark Master UI (`:8080`): dùng SSH Port Forwarding qua `vm-edge` (`ssh -L ... azureuser@<VM_EDGE_PUBLIC_IP>`) để tránh mở cổng quản trị ra Internet.

## 3. Chạy nén tệp Delta (Compaction) thủ công

CronJob `spark-maintenance` tự động chạy `maintenance.py` mỗi 30 phút. Trước các đợt benchmark hoặc khi bảng Gold tích tụ nhiều phiên bản nhỏ, có thể kích hoạt thủ công một lần:

```bash
kubectl -n iot-streaming create job --from=cronjob/spark-maintenance spark-opt-manual
kubectl -n iot-streaming logs -f job/spark-opt-manual
```

## 4. Chạy benchmark và kiểm thử chịu lỗi

Chạy từ `vm-loadgen` (`10.10.1.4`) để không tranh CPU với `vm-edge`:

```bash
# Chạy đủ các bậc tải theo scripts/run-benchmark.sh
bash scripts/run-benchmark.sh \
  --mqtt-host 10.10.1.5 --mqtt-port 31883 \
  --kafka-bootstrap 10.10.1.5:<KAFKA_EXTERNAL_NODEPORT> \
  --duration 60 --cooldown 15
```

Để kiểm thử chịu lỗi Kafka (Failover), chạy riêng mốc `15k` trong 180 giây rồi tắt nóng `vm-kafka-2` (`az vm deallocate -g rg-iot-sub2-kafka -n vm-kafka-2 --no-wait`), theo dõi quá trình bầu Leader trên Kafbat UI và khả năng tiếp tục xử lý trên Dashboard, sau đó khởi động lại `vm-kafka-2` để cụm phục hồi đủ 3/3 broker.

## 5. Khắc phục các sự cố thường gặp

| Triệu chứng | Nguyên nhân phổ biến | Cách xử lý |
|---|---|---|
| SSH hoặc Dashboard bị timeout | IP public thay đổi hoặc `vm-edge` đang ở trạng thái `deallocated` | Kiểm tra `az vm get-instance-view`, bật `vm-edge` và chạy `scripts/update-my-ip.ps1` |
| `spark-driver` bị `OOMKilled` | Lô catch-up quá lớn hoặc giới hạn RAM thấp | Kiểm tra `MAX_OFFSETS_PER_TRIGGER` (`300000`) và đảm bảo limit RAM của `spark-driver` là `2560Mi` |
| `ConcurrentAppendException` trên Delta `MERGE` | CronJob `OPTIMIZE` chạy trùng thời điểm Spark streaming đang `MERGE` | `spark_processor.py` đã tích hợp cơ chế retry tự động; nếu tái diễn liên tục, giãn lịch CronJob `spark-maintenance` |
| `Batch Duration` vượt chu kỳ 15 giây kéo dài | Tải vượt ngưỡng bão hòa của `Standard_B2as_v2` (~15.000 msg/s) hoặc bảng tích tụ nhiều tệp nhỏ | Chạy `spark-opt-manual` để nén tệp; hạ tải generator hoặc nâng cấp SKU VM |
| Dashboard không đọc được Gold | Thiếu hoặc sai giá trị trong Secret `adls-credentials` | Kiểm tra `kubectl -n iot-streaming get secret adls-credentials` và quyền `Storage Blob Data Contributor` của Service Principal trên `stiotlakehouse2026lan` |
