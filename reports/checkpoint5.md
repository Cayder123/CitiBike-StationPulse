# BÁO CÁO TIẾN ĐỘ CHECKPOINT 5: STORAGE & SERVING — CITIBIKE STATIONPULSE

- **Tên đồ án:** CitiBike-StationPulse: Pipeline Lưu Trữ & Phục Vụ Dữ Liệu Trạm Citi Bike Bằng PySpark
- **Học phần:** Dữ Liệu Lớn (Big Data) — Buổi 12 • Checkpoint 5 (Storage & Serving)
- **Repository GitHub:** https://github.com/Cayder123/CitiBike-StationPulse
- **Mốc kế thừa (Checkpoint 4 Freeze):** Tag `checkpoint-4` / Commit `5a04a04` (baseline `src/pipeline_optimized.py`)
- **Snapshot đầu vào:** `JC-202401-citibike-tripdata.csv.zip` (1,883,296 bytes | 50,661 dòng raw | SHA-256: `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15`)
- **Môi trường thực thi:** Windows 11 (64-bit), Python 3.12.10, Eclipse Temurin JDK 21.0.13.1 LTS, PySpark/Spark 3.5.10 (`local[*]`, `HADOOP_HOME=C:\hadoop`)

---

## 1. Kiến Trúc Lưu Trữ & Storage Decision

### 1.1. Sơ đồ kiến trúc 4 tầng (Bronze → Silver → Gold → Serving)

```mermaid
flowchart LR
    B["BRONZE (Immutable Raw)\nJC-202401 ZIP + manifest.json\n50,661 dòng | 1,883,296 B"] --> S["SILVER (Clean Parquet)\ndata/silver/citibike_trips/\n49,838 dòng | 2 files | 2,890,967 B"]
    B --> R["SILVER REJECTED (Parquet)\ndata/silver/citibike_trips_rejected/\n823 dòng + reject_reason | 35,701 B"]
    S --> G1["GOLD: gold_hourly_station_flow\nGrain: (station_id, ride_date, ride_hour)\n32,677 dòng | 222,537 B"]
    S --> G2["GOLD: gold_daily_station_flow\nGrain: (station_id, ride_date)\n2,636 dòng | 19,493 B"]
    S --> G3["GOLD: gold_member_usage\nGrain: (member_casual, day_type)\n4 dòng | 2,056 B"]
    G1 --> SV["SERVING (Spark SQL)\nsrc/serving_query.py\nTop 5 thiếu/dư xe, Member vs Casual"]
    G2 --> SV
    G3 --> SV
```

### 1.2. Bảng quyết định lưu trữ (Storage Decision)

| Tiêu chí | Lựa chọn | Lý do kỹ thuật |
|---|---|---|
| **Tầng Bronze** | Giữ nguyên `.csv.zip` + `manifest.json` | Bảo toàn dữ liệu gốc bất biến để đối chiếu, rerun và kiểm toán SHA-256. |
| **Định dạng Silver & Gold** | **Parquet (`snappy`)** | Lưu dạng cột, giữ schema chặt chẽ (`Timestamp`, `Date`, `Long`), hỗ trợ column pruning & filter pushdown; giảm **73.90%** dung lượng so với CSV. |
| **Partition Key** | **Unpartitioned (`coalesce(2)`)** cho Silver 1 tháng (`49,838` dòng) | Tránh **small-file problem**: nếu partition theo `ride_id` sẽ sinh ~50k file; ngay cả `partitionBy(ride_date)` trên 1 tháng cũng tạo **31 file nhỏ (~103.8 KB/file)** và tăng **+327.8 KB** metadata overhead so với 2 file (~1.45 MB/file). Script vẫn hỗ trợ `--partition-by-date` để benchmark. |
| **Serving Technology** | **Spark SQL** đọc trực tiếp từ Gold Parquet | Workload hiện tại là batch BI/điều phối quy mô ~244 KB tầng Gold; chưa cần vận hành MongoDB/PostgreSQL riêng. Sẵn sàng đẩy Gold sang DB khi có yêu cầu API thấp độ trễ / tải tăng 100x. |
| **Chính sách cập nhật** | **Controlled Overwrite** theo batch snapshot | Mỗi lần chạy lại trên cùng snapshot sẽ `overwrite` thư mục `data/silver/` và `data/gold/` thuộc quyền sở hữu pipeline, tuyệt đối không `append` gây trùng và không chạm `data/raw/`. |

---

## 2. Cây Thư Mục Dữ Liệu, Schema & Grain

```text
D:\CitiBike-StationPulse\data\
├── raw\citibike_trips\ingest_date=2026-10-23\run_20261023T151905_908843Z\
│   ├── JC-202401-citibike-tripdata.csv.zip   (1,883,296 B | 50,661 rows)
│   └── manifest.json
├── dim_stations\station_dimension.csv         (7,584 B | 127 stations)
├── silver\
│   ├── citibike_trips\                        (2 Parquet files | 2,890,967 B | 49,838 rows)
│   └── citibike_trips_rejected\               (1 Parquet file  |    35,701 B | 823 rows)
└── gold\
    ├── gold_hourly_station_flow\              (1 Parquet file  |   222,537 B | 32,677 rows)
    ├── gold_daily_station_flow\               (1 Parquet file  |    19,493 B | 2,636 rows)
    └── gold_member_usage\                     (1 Parquet file  |     2,056 B | 4 rows)
```

| Bảng | Grain duy nhất | Số dòng | Số file | Dung lượng (bytes) | Kiểm tra grain |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `silver/citibike_trips` | `ride_id` | 49,838 | 2 | 2,890,967 | `49,838 == 49,838` |
| `silver/citibike_trips_rejected` | `ride_id + started_at + reject_reason` | 823 | 1 | 35,701 | `2` non-positive + `821` `<60s` cùng trạm |
| `gold_hourly_station_flow` | `(station_id, ride_date, ride_hour)` | 32,677 | 1 | 222,537 | `32,677 == 32,677` |
| `gold_daily_station_flow` | `(station_id, ride_date)` | 2,636 | 1 | 19,493 | `2,636 == 2,636` |
| `gold_member_usage` | `(member_casual, day_type)` | 4 | 1 | 2,056 | `4 == 4` |

Xem chi tiết kiểu dữ liệu, null policy và công thức KPI tại [docs/data_dictionary.md](../docs/data_dictionary.md).

---

## 3. Kết Quả Serving Layer (Spark SQL Chạy Thật)

Chạy bằng lệnh:
```powershell
.\.venv\Scripts\python.exe src/serving_query.py --date 2024-01-15 --output-md reports/serving_output_sample.md
```

- **Snapshot:** `JC-202401` | **Filter:** `ride_date = '2024-01-15'` | **Timestamp:** `2026-12-16 01:35:34 UTC`
- **Query 1A — Top 5 Trạm Thiếu Xe (`gold_daily_station_flow`, đơn vị: trips):**
  1. `JC115` (Grove St PATH): `departures=67`, `arrivals=46`, `net_flow=-21`
  2. `HB202` (14 St Ferry - 14 St & Shipyard Ln): `departures=22`, `arrivals=10`, `net_flow=-12`
  3. `JC009` (Hamilton Park): `departures=34`, `arrivals=26`, `net_flow=-8`
  4. `HB402` (Madison St & 1 St): `departures=26`, `arrivals=18`, `net_flow=-8`
  5. `JC057` (Riverview Park): `departures=11`, `arrivals=5`, `net_flow=-6`
- **Query 1B — Top 5 Trạm Dư Xe (`gold_daily_station_flow`, đơn vị: trips):**
  `HB102` (`+6`), `JC066` (`+6`), `HB103` (`+6`), `JC110` (`+6`), `HB409` (`+5`).
- **Query 2 — Hành Vi Người Dùng (`gold_member_usage`, đơn vị: trips, %, giây):**
  - `member` / `weekday`: **34,136** chuyến (**68.49%**), trung bình **470.59s** (7.84 phút)
  - `member` / `weekend`: **7,878** chuyến (**15.81%**), trung bình **484.30s** (8.07 phút)
  - `casual` / `weekday`: **5,649** chuyến (**11.33%**), trung bình **766.97s** (12.78 phút)
  - `casual` / `weekend`: **2,175** chuyến (**4.36%**), trung bình **882.33s** (14.71 phút)

Chi tiết đầy đủ 4 bảng truy vấn xem tại [reports/serving_output_sample.md](serving_output_sample.md).

---

## 4. Benchmark Công Bằng (CSV vs Parquet) & Execution Plan

Thực hiện theo đúng quy trình Slide 16–18 trong `src/benchmark_cp5.py --runs 5`:
- **Cố định:** cùng tập Silver 49,838 dòng, cùng SparkSession (`local[*]`, `spark.sql.shuffle.partitions=4`), cùng truy vấn lọc `ride_date == '2024-01-15'` và gom nhóm theo `(start_station_id, member_casual)` (146 dòng kết quả), **không dùng `.cache()`**.
- **Giao thức đo:** 1 lần warm-up loại trừ mỗi định dạng + **5 lượt đo luân phiên** (`csv -> parquet -> parquet_partitioned` xoay vòng).

| Định dạng | Số file | Tổng Bytes | TB Bytes/file | 5 lần chạy (s) | Median (s) | CV (%) | Tiết kiệm dung lượng vs CSV | Speedup vs CSV | Kết quả |
| :--- | :---: | :---: | :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| **CSV (none)** | 2 | 11,077,511 | 5,538,755.5 | `[0.2292, 0.1543, 0.1909, 0.1622, 0.1393]` | **0.1622** | 20.32% | 0.00% | 1.00x | PASS (146 rows) |
| **Parquet (Snappy, unpartitioned)** | 2 | **2,890,997** | 1,445,498.5 | `[0.1422, 0.1221, 0.1225, 0.1076, 0.1038]` | **0.1221** | 12.71% | **+73.90%** | **1.33x** | PASS (146 rows) |
| **Parquet Partitioned (`ride_date`)** | 31 | 3,218,755 | 103,830.8 | `[0.1166, 0.1422, 0.1066, 0.1261, 0.1078]` | **0.1166** | 12.26% | +70.94% | **1.39x** | PASS (146 rows) |

### Phân tích Execution Plan (`explain("formatted")`)
- **CSV (`reports/explain_cp5_csv.txt`):** `Batched: false`, đọc tuần tự từng dòng văn bản và parse chuỗi; vẫn cần bước `(2) Filter` sau `Scan csv` vì CSV không có thống kê cột/row-group.
- **Parquet Unpartitioned (`reports/explain_cp5_parquet.txt`):** `Batched: true` (Vectorized reader), `ReadSchema` chỉ đọc đúng **4/18 cột** (`ride_date, duration_sec, start_station_id, member_casual`) — bỏ qua 14 cột còn lại trên đĩa; `PushedFilters: [IsNotNull(ride_date), EqualTo(ride_date,2024-01-15)]`.
- **Parquet Partitioned (`reports/explain_cp5_parquet_part.txt`):** Xuất hiện `PartitionFilters: [isnotnull(ride_date), (ride_date = 2024-01-15)]`, loại bỏ hoàn toàn node `(2) Filter` và chỉ đọc thư mục `ride_date=2024-01-15` (1/31 ngày). Tuy nhiên ở quy mô 49.8k dòng, chi phí tạo **31 file nhỏ (~103.8 KB/file)** làm tổng dung lượng tăng thêm **+327,758 bytes** so với unpartitioned.
- **Giới hạn `local[*]`:** Vì dữ liệu chỉ ~2.8–11 MB chạy trên SSD cục bộ và chịu ảnh hưởng OS page cache ở mức sub-second (~0.11–0.16s, CV 12–20%), speedup `1.33x–1.39x` chỉ mang tính tham chiếu trong môi trường local; bằng chứng tin cậy và khái quát nhất là **mức giảm 73.90% dung lượng** và **cơ chế Column Pruning / Partition Pruning** trong Execution Plan.

---

## 5. Quality Gate & Rerun Idempotency

Kết quả từ `src/quality_gate_cp5.py --check-rerun` ([reports/quality_report_cp5.md](quality_report_cp5.md)):
1. **Bronze → Silver:** `Bronze (50,661) == Accepted (49,838) + Rejected (823)` (`2` non_positive_duration, `821` same_station_under_1min) — **PASS**.
2. **Silver Gate:** Đúng 18 cột contract; `ride_id` unique & non-null `49,838/49,838`; `0` timestamp lỗi hoặc chuyến `<60s` cùng trạm — **PASS**.
3. **Gold Grain & Anti-Double-Count:**
   - Grain unique 100%: `gold_hourly` (`32,677/32,677`), `gold_daily` (`2,636/2,636`), `gold_member` (`4/4`).
   - Tổng chuyến `gold_member_usage = 49,838 == Silver`.
   - Tổng `departures = 49,837` (khớp `49,838 - 1` chuyến null `start_station_id`), tổng `arrivals = 49,671` (khớp `49,838 - 167` chuyến null `end_station_id`), `net_flow = -166` — **PASS**.
4. **Serving Gate:** Khớp 100% từng khóa với bảng Gold cho `2024-01-15` — **PASS**.
5. **Rerun Gate:** Chạy `storage_pipeline.py` lần 2 trên cùng snapshot; SHA-256 file Bronze bất biến (`d59d149f...`), SHA-256 logic của cả 5 bảng Silver/Gold giống hệt Run 1 (**0 nhân đôi dòng**) — **PASS**.

---

## 6. Chuẩn Bị Cầu Nối Buổi 13–14 (Kafka & Streaming)

- **Nguồn dữ liệu streaming dự kiến:** Feed GBFS thời gian thực (`station_information` & `station_status`, đã có `src/ingest_gbfs.py` từ Checkpoint 2).
- **Yêu cầu độ trễ (Latency):** TTL của GBFS là **60 giây** → micro-batch **30–60 giây** qua Kafka → Spark Structured Streaming.
- **Giữ nguyên Output Contract:** Dữ liệu streaming ghi vào tầng Silver streaming (`watermark` + dedupe theo `(station_id, last_reported)`) và cập nhật/join với Gold `gold_hourly_station_flow` / `gold_daily_station_flow` để giữ nguyên giao diện truy vấn cho `serving_query.py` và bổ sung thông tin `num_bikes_available` / `num_docks_available` thực tế.

---

## 7. Trả Lời 5 Câu Hỏi Phản Biện (Slide 25) & Exit Ticket (Slide 30)

### 5 Câu Hỏi Phản Biện
1. **Tại sao không lưu toàn bộ dữ liệu ở một database duy nhất?**  
   Tách 4 tầng giúp Bronze giữ nguyên bản chi phí rẻ để audit/rerun; Silver (Parquet columnar) dùng chung cho nhiều bài toán phân tích với chi phí lưu trữ giảm 73.9%; Gold/Serving giữ bảng tổng hợp nhỏ (~244 KB) trả lời truy vấn nhanh và chống tính sai công thức.
2. **Vì sao không partition theo `ride_id`, mà chọn unpartitioned (hoặc `ride_date` khi lớn)?**  
   `ride_id` có cardinality ~50k giá trị duy nhất → tạo hàng chục nghìn thư mục/file nhỏ. Thử nghiệm thực tế cho thấy ngay cả partition theo `ride_date` trên 1 tháng cũng tạo **31 file nhỏ (~103.8 KB/file)** và tăng **+327.8 KB** so với unpartitioned (2 file, ~1.45 MB/file).
3. **Nếu dữ liệu tăng 100 lần (~5 triệu dòng/tháng hoặc nhiều năm) thì layout thay đổi thế nào?**  
   Chuyển sang `partitionBy("year", "month")` hoặc `partitionBy("ride_date")` kết hợp `coalesce`/`repartition` giữ kích thước file **64–128 MB/file**, và tách Serving sang PostgreSQL/ClickHouse/MongoDB (upsert theo unique key) cho API/dashboard nhiều người dùng.
4. **Làm sao biết Gold không bị double count?**  
   Silver dedupe theo `ride_id` bằng `Window.partitionBy("ride_id")`; `station_dimension.csv` được kiểm tra duy nhất 127 `station_id` trước khi broadcast left join; và `quality_gate_cp5.py` kiểm chứng tự động grain uniqueness + đối soát tổng `SUM(total_trips) == 49,838`, `departures == 49,837`, `arrivals == 49,671`.
5. **Chạy lại pipeline hai lần trên cùng snapshot có thay đổi kết quả không?**  
   Không. Run 1 và Run 2 cho ra kết quả logic **giống hệt 100%** trên cả 5 bảng Silver/Gold (đã xác minh SHA-256 logic trong `reports/quality_report_cp5.md`) và file Bronze không thay đổi (`d59d149f...`).

### Exit Ticket (4 Câu Rời Lớp — Slide 30)
1. **Lựa chọn lưu trữ quan trọng nhất hôm nay là gì?**  
   Lưu Silver & Gold bằng **Parquet (`snappy`)** không partition (`coalesce(2)`) cho tập dữ liệu 49.8k dòng, giữ Bronze `.csv.zip` bất biến và tách 3 bảng Gold có grain tường minh.
2. **Kết quả benchmark nào đáng tin nhất? Vì sao?**  
   Mức **giảm 73.90% dung lượng** (`11.08 MB` CSV → `2.89 MB` Parquet) cùng bằng chứng Execution Plan (`Batched: true`, `ReadSchema` chỉ đọc 4/18 cột, `PartitionFilters`) là đáng tin nhất, vì ở quy mô nhỏ trên SSD local thời gian sub-second (~0.12–0.16s) dễ bị nhiễu bởi OS page cache.
3. **Một rủi ro correctness hoặc vận hành còn tồn tại?**  
   `overwrite` thư mục Parquet trên local filesystem không có tính giao dịch nguyên tử (ACID) như Delta Lake/Iceberg — nếu job bị ngắt giữa chừng khi đang ghi đè, thư mục đích có thể rơi vào trạng thái lở dở (khắc phục tạm bằng rerun sạch và kiểm tra `quality_gate_cp5.py`, dài hạn nâng cấp lên Delta/staging-rename).
4. **Bước tiếp theo, người thực hiện, commit hiện tại?**  
   Tích hợp stream GBFS `station_status` qua Kafka + Spark Structured Streaming ở Buổi 13 (nhóm StationPulse), giữ nguyên output contract Gold đã chốt từ commit Checkpoint 5.

---

## 8. Hướng Dẫn Chạy Tái Lập Từ Đầu

```powershell
.\.venv\Scripts\python.exe src/storage_pipeline.py
.\.venv\Scripts\python.exe src/quality_gate_cp5.py --check-rerun --date 2024-01-15 --output-md reports/quality_report_cp5.md
.\.venv\Scripts\python.exe src/serving_query.py --date 2024-01-15 --output-md reports/serving_output_sample.md
.\.venv\Scripts\python.exe src/benchmark_cp5.py --runs 5
.\.venv\Scripts\python.exe -m pytest tests -v
```
