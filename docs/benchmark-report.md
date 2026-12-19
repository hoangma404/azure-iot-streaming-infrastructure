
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

Mode A đánh giá toàn bộ luồng ingestion MQTT. Mode B đánh giá khả năng tiếp nhận dữ liệu trực tiếp của Kafka, bỏ qua EMQX và MQTT Bridge. *Phạm vi benchmark của nhóm chỉ gồm Mode A; Mode B được Generator hỗ trợ nhưng không nằm trong các mốc kiểm thử.*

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

Nhóm thực hiện 4 mốc kiểm thử, bao gồm 3 mốc đánh giá hiệu năng và 1 mốc kiểm tra khả năng chịu lỗi.

| Mốc | Chế độ | Target (msg/s) | Thời gian |
|---|---|---:|---:|
| Baseline | MQTT | 50 | 60 giây |
| Medium Load | MQTT | 5.000 | 60 giây |
| High Load | MQTT | 15.000 | 60 giây |
| Kafka Failover | MQTT | 15.000 | Trong quá trình kiểm thử |

**Lưu ý:** Target là mức tải đặt ra cho Generator, không phải Throughput thực tế mà hệ thống đã xử lý thành công.

**Phạm vi đợt kiểm thử:** Nhóm thực hiện 4 bài kiểm thử trong bảng trên (Mode A – MQTT, tối đa 15.000 msg/s). Các nội dung ngoài phạm vi được nêu tại mục 3.6.

### 3.2. Mốc 1 – Baseline (50 msg/s)

**Mục tiêu:** Thiết lập trạng thái hoạt động cơ bản của hệ thống khi tải thấp.

Cấu hình:
- Mode A – MQTT.
- Target: 50 msg/s.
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
| Target Throughput | 50 msg/s |
| Actual Throughput | ~50 msg/s |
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

![Dashboard 5k](images/benchmark/Moc2(3).png)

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

*Hình 8. Kafka Cluster sau khi broker phục hồi.*

![Dashboard sau Failover](images/benchmark/Moc4_C.png)

*Hình 9. Dashboard Pipeline & Độ trễ sau Failover ở mức tải 15.000 msg/s: Throughput xử lý và Ingest từ Kafka quanh mức 15.000 msg/s; Spark Batch Duration nhiều thời điểm vượt chu kỳ 15 giây (batch cuối 19,78 giây, đỉnh khoảng 65 giây); Độ trễ dữ liệu 159,10 giây; Chất lượng dữ liệu 99,49%.*

## 4. Nhận xét và đánh giá

### 4.1. Đánh giá hiệu năng

**Đánh giá chung:**

Kết quả cho thấy khi tốc độ dữ liệu đầu vào tăng, thời gian xử lý và độ trễ của Pipeline cũng có xu hướng tăng. Cần tiếp tục theo dõi và đánh giá khả năng xử lý của Spark, Kafka cũng như mức sử dụng tài nguyên hạ tầng.

Các số liệu được tổng hợp từ kết quả kiểm thử và ảnh Dashboard tại những thời điểm quan sát. Throughput trên Dashboard phản ánh tốc độ xử lý tại thời điểm ghi nhận, không được sử dụng thay thế cho tốc độ phát trung bình của Generator trong toàn bộ lần chạy benchmark.

### 4.2. Đánh giá khả năng xử lý dữ liệu

Hệ thống ghi nhận và phân loại dữ liệu bất thường, đưa các bản ghi không hợp lệ vào Quarantine. Các tầng Bronze, Silver và Gold được sử dụng để lưu trữ dữ liệu theo từng giai đoạn xử lý, phục vụ truy vấn và hiển thị trên Dashboard.

### 4.3. Đánh giá khả năng chịu lỗi

Trong quá trình Kafka Failover, dù một broker gặp sự cố, hệ thống vẫn duy trì hoạt động và tiếp tục tiếp nhận, xử lý dữ liệu. Điều này cho thấy cơ chế dự phòng và replication của Kafka giúp Pipeline duy trì khả năng vận hành khi xảy ra lỗi ở một broker.

### 4.4. Hạn chế

- Tại mức tải khoảng 15.000 msg/s, Spark Batch Duration nhiều lần vượt chu kỳ xử lý 15 giây và Freshness Lag tăng (Hình 9).
- Spark Batch Duration và Freshness Lag tăng khi tải đầu vào lớn.
- Tài nguyên VM có thể ảnh hưởng đến khả năng xử lý khi hệ thống chịu tải cao.

## 5. Kết luận

Qua các bài kiểm thử, nhóm đã đánh giá khả năng tiếp nhận, xử lý, lưu trữ dữ liệu và phản ứng của hệ thống khi Kafka gặp sự cố. Kết quả cho thấy hệ thống vận hành được ở nhiều mức tải, nhưng vẫn còn giới hạn về throughput, độ trễ và khả năng phục hồi ISR. 

Các kết quả được ghi nhận từ Generator, Kafka/Kafbat UI, Spark UI, Dashboard và Azure Data Lake Storage Gen2 trong quá trình kiểm thử thực tế.