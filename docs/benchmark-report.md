
# Benchmark Report – Azure IoT Streaming Platform

## 1. Mục tiêu kiểm thử

Báo cáo trình bày kết quả kiểm thử hiệu năng (Performance Benchmark) và khả năng chịu lỗi (Fault Tolerance) của hệ thống Azure IoT Streaming Platform.

Mục tiêu kiểm thử:
- Đánh giá khả năng tiếp nhận và xử lý dữ liệu IoT ở nhiều mức tải.
- Theo dõi Throughput, Spark Batch Duration và Freshness Lag.
- Đánh giá khả năng xử lý dữ liệu bất thường (Anomaly) và dữ liệu không hợp lệ (Quarantine).
- Kiểm tra khả năng xử lý của kiến trúc MQTT → Kafka → Spark → Delta Lake.
- Kiểm chứng dữ liệu Lakehouse và tính năng Delta Time Travel.

## 2. Môi trường và cấu hình Benchmark

### 2.1. Kiến trúc kiểm thử

Hệ thống sử dụng hai chế độ đưa dữ liệu vào:

**Mode A – MQTT**
Generator → EMQX → MQTT Bridge (3 replicas) → Kafka (3 brokers) → Spark Structured Streaming → ADLS Gen2 (Delta Lake) → Streamlit Dashboard.

**Mode B – Kafka Direct**
Generator → Kafka → Spark Structured Streaming → ADLS Gen2 (Delta Lake) → Streamlit Dashboard.

Mode A đánh giá toàn bộ luồng ingestion MQTT. Mode B đánh giá khả năng tiếp nhận dữ liệu trực tiếp của Kafka, bỏ qua EMQX và MQTT Bridge.

### 2.2. Cấu hình kiểm thử

| Thông số | Giá trị |
|---|---|
| Số lượng cảm biến | 100 hoặc 1.000, tùy mốc |
| Thời gian mỗi lần kiểm thử | 60 giây |
| Số MQTT Bridge | 3 replicas |
| Số Kafka Brokers | 3 |
| Kafka Partitions | 12 |
| Replication Factor | 3 |
| Tỷ lệ dữ liệu bất thường | 4% |
| Tỷ lệ dữ liệu lỗi dự kiến | Khoảng 0,5% |
| Nền tảng xử lý | Apache Spark Structured Streaming |
| Lưu trữ | Azure Data Lake Storage Gen2 |
| Định dạng dữ liệu | Delta Lake |

## 3. Kết quả Benchmark

### 3.1. Tổng hợp các mốc kiểm thử

Nhóm thực hiện 5 mốc kiểm thử, bao gồm 4 mốc đánh giá hiệu năng và 1 mốc kiểm tra khả năng chịu lỗi.

| Mốc | Chế độ | Target (msg/s) | Thời gian |
|---|---|---:|---:|
| Baseline | MQTT | 50 | 60 giây |
| Medium Load | MQTT | 5.000 | 60 giây |
| High Load | MQTT | 15.000 | 60 giây |
| Maximum Load | Kafka Direct | 40.000 | 60 giây |
| Kafka Failover | MQTT | 15.000 | Trong quá trình kiểm thử |

**Lưu ý:** Target là mức tải đặt ra cho Generator, không phải Throughput thực tế mà hệ thống đã xử lý thành công.

### 3.2. Mốc 1 – Baseline (50 msg/s)

**Mục tiêu:** Thiết lập trạng thái hoạt động cơ bản của hệ thống khi tải thấp.

Cấu hình:
- Mode A – MQTT.
- Target: 40 msg/s.
- Duration: 60 giây.
- Số lượng cảm biến: 100.

Các chỉ số cần ghi nhận:
- Throughput thực tế.
- Spark Batch Duration.
- Freshness Lag.
- Số lượng cảm biến hoạt động.
- Tỷ lệ xử lý thành công.

**Kết quả thực tế:**

| Chỉ số | Giá trị |
|---|---|
| Target Throughput | 40 msg/s |
| Actual Throughput | ~40 msg/s |
| Spark Batch Duration | 7.43 s |
| Freshness Lag | 7.70 s |
| Processing Errors | 3 lỗi |

**Hình ảnh minh chứng:**

![Baseline Dashboard](images/benchmark/Moc_1.png)
![Baseline Dashboard](images/benchmark/Moc_1(1).png)

*Hình 1. Dashboard tại mốc Baseline.*

### 3.3. Mốc 2 – Medium Load (5.000 msg/s)

**Mục tiêu:** Đánh giá khả năng xử lý dữ liệu khi tăng tải lên 5.000 msg/s.

Cấu hình:
- Mode A – MQTT.
- Target: 5.000 msg/s.
- Duration: 60 giây.
- Số lượng cảm biến: 1.000.
- Tỷ lệ anomaly: 4%.
- Tỷ lệ bản ghi lỗi dự kiến: khoảng 0,5%.

Các nội dung đánh giá:
- Throughput tăng so với Baseline.
- Spark Batch Duration khi tải tăng.
- Top-30 thiết bị có nhiệt độ và độ rung cao nhất.
- Khả năng phân loại dữ liệu bất thường.
- Số lượng bản ghi được đưa vào Quarantine.

**Kết quả thực tế:**

| Chỉ số | Giá trị |
|---|---|
| Target Throughput | 5.000 msg/s |
| Actual Throughput | ~6,400 msg/s |
| Spark Batch Duration | 11.32 s |
| Freshness Lag | 11.54 s |
| Anomaly Records | 2,969 |
| Quarantine Records | 382 |
| Processing Errors | 367 lỗi |

**Hình ảnh minh chứng:**

![Dashboard 5k](images/benchmark/Moc2.png)
![Dashboard 5k](images/benchmark/Moc2(2).png)

*Hình 2. Dashboard và Top-30 thiết bị tại mốc 5.000 msg/s.*

![Dashboard 5k](images/benchmark/Moc2(3))

*Hình 3. Dữ liệu lỗi được phân loại vào Quarantine.*

### 3.4. Mốc 3 – High Load MQTT (15.000 msg/s)

**Mục tiêu:** Đánh giá khả năng xử lý của toàn bộ tầng ingestion MQTT và Spark ở mức tải cao.

Cấu hình:
- Mode A – MQTT.
- Target: 15.000 msg/s.
- Duration: 60 giây.
- EMQX và 3 MQTT Bridge replicas.
- Kafka 3 brokers.
- Spark Structured Streaming.

Các nội dung đánh giá:
- Throughput đầu vào qua EMQX và MQTT Bridge.
- Khả năng phân phối dữ liệu vào Kafka.
- Spark Batch Duration.
- Freshness Lag.
- Số lượng bản ghi được xử lý và ghi vào Lakehouse.

**Kết quả thực tế:**

| Chỉ số | Giá trị |
|---|---|
| Target Throughput | 15.000 msg/s |
| Actual Generator Rate | 15.100 msg/s |
| Actual Pipeline Throughput | 12,455 rec/s |
| Spark Batch Duration | 23.97 s |
| Freshness Lag | 69.69 s |
| Processing Errors | 1,456 lỗi |

**Hình ảnh minh chứng:**

![Dashboard 15k](images/benchmark/Moc3.png)

*Hình 4. Dashboard giám sát Pipeline tại mức tải 15.000 msg/s.*

![Kafbat 15k](images/benchmark/Moc3(1).png)

*Hình 5. Kafka Topic và thông tin Partitions trên Kafbat UI.*

### 3.5. Mốc 4 – Kafka Fault Tolerance (15.000 msg/s)

**Mục tiêu:** Kiểm tra khả năng chịu lỗi và phục hồi của Kafka Cluster khi một broker bị dừng đột ngột trong lúc hệ thống đang tiếp nhận dữ liệu.

Cấu hình:
- Mode A – MQTT.
- Target: 15.000 msg/s.
- Kafka Cluster gồm 3 brokers.
- Thực hiện tắt nóng `vm-kafka-2`.

**Trạng thái A – Trước khi xảy ra sự cố**

- 3/3 Kafka Brokers hoạt động.
- 12/12 Partitions có ISR đầy đủ (3/3).
- Kafka Cluster hoạt động bình thường.

![Before Failover](images/benchmark/Moc4.png)

*Hình 6. Kafka Cluster trước khi tắt broker.*

**Trạng thái B – Trong khi xảy ra sự cố**

- `vm-kafka-2` được tắt nóng.
- Theo dõi trạng thái Kafka Brokers và Partitions trên Kafbat UI.
- Kiểm tra quá trình bầu lại Leader.
- Theo dõi Dashboard và khả năng tiếp tục xử lý dữ liệu.

![During Failover](images/benchmark/Moc4_B.png)

*Hình 7. Trạng thái Dashboard trong quá trình Failover.*

**Trạng thái C – Sau khi phục hồi**

- Khởi động lại `vm-kafka-2`.
- Kiểm tra broker tham gia lại Kafka Cluster.
- Kiểm tra quá trình phục hồi ISR.
- Đối chiếu dữ liệu và kiểm tra các bản ghi bị mất hoặc trùng lặp.

![After Failover](images/benchmark/Moc4C1.png)

*Hình 10. Kafka Cluster sau khi broker phục hồi.*

## 4. Nhận xét và đánh giá

### 4.1. Đánh giá hiệu năng

Phân tích sự thay đổi của Throughput, Spark Batch Duration và Freshness Lag qua từng mức tải.

- Baseline: [Nhận xét].
- Medium Load: [Nhận xét].
- High Load MQTT: [Nhận xét].
- Maximum Load Kafka Direct: [Nhận xét].

Cần phân biệt Throughput của Generator, Kafka và Pipeline xử lý thực tế. Không sử dụng Target Rate thay cho kết quả đo được.

### 4.2. Đánh giá khả năng xử lý dữ liệu

Đánh giá khả năng phát hiện anomaly, phân loại dữ liệu lỗi vào Quarantine và ghi dữ liệu vào các tầng Bronze, Silver, Gold.

### 4.3. Đánh giá khả năng chịu lỗi

Dựa trên kết quả Kafka Failover, đánh giá khả năng bầu lại Leader, phục hồi ISR và duy trì hoạt động của Pipeline trong khi broker gặp sự cố.

### 4.4. Hạn chế

[Ghi nhận các vấn đề thực tế như Throughput chưa đạt target, Spark Batch Duration tăng, Freshness Lag cao, Kafka consumer lag hoặc giới hạn tài nguyên VM.]

## 5. Kết luận

Thông qua các bài kiểm thử hiệu năng và khả năng chịu lỗi, nhóm đánh giá khả năng tiếp nhận, xử lý và lưu trữ dữ liệu của Azure IoT Streaming Platform trên các mức tải khác nhau.

Kết quả benchmark được sử dụng để đánh giá giới hạn hiệu năng của hệ thống, khả năng xử lý dữ liệu bất thường và mức độ phục hồi khi Kafka gặp sự cố.

Các kết quả và hình ảnh trong báo cáo được thu thập từ Generator, Kafka/Kafbat UI, Spark UI, Dashboard và Azure Data Lake Storage Gen2 trong quá trình kiểm thử thực tế.