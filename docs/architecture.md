# StationPulse: System Architecture & Ingestion Pipeline

## 1. Overview & Project Goal

StationPulse is an academic big-data pipeline designed to analyze Citi Bike trip demand and evaluate station bike imbalance in the New York City / Jersey City metropolitan area using Apache Spark (PySpark).

The project covers the Checkpoint 2 ingestion pipeline and an initial January 2024 analytics step:
- **Checkpoint 2**: Environment setup, robust data ingestion, immutable raw storage, cryptographic audit manifests, log sanitization, safe rerun isolation, and PySpark raw data verification.
- **Analytics**: PySpark hourly pickup/dropoff aggregations and station net-flow proxy for the `JC-202401` archive. Additional periods and modeling are outside the current scope.

---

## 2. High-Level Architecture Diagram

```mermaid
flowchart TD
    subgraph Data_Sources["1. Official Data Sources"]
        S3["AWS S3 Tripdata Archive\n(Monthly CSV/ZIP)\nhttps://citibikenyc.com/system-data"]
        GBFS["Live GBFS Endpoint\ngbfs.json\n(station_information & station_status)"]
    end

    subgraph Ingestion_Engine["2. Ingestion Engine (Python 3.11)"]
        TripIngest["ingest_trips.py\n- Streaming Download\n- Exponential Backoff\n- Atomic .tmp Rename\n- SHA-256 Checksum"]
        GBFSIngest["ingest_gbfs.py\n- Dynamic Feed Discovery\n- Live Realtime Snapshots\n- Zero-Poll Immutable Capture"]
    end

    subgraph Raw_Storage["3. Immutable Raw Storage"]
        RawTrips["data/raw/citibike_trips/\ningest_date=YYYY-MM-DD/run_YYYYMMDDTHHMMSS_ffffffZ[_NN]/\n- <source_file>.zip\n- manifest.json"]
        RawGBFS["data/snapshots/gbfs/\ningest_date=YYYY-MM-DD/run_YYYYMMDDTHHMMSS_ffffffZ[_NN]/\n- station_information.json\n- station_status.json\n- manifest.json"]
    end

    subgraph Verification_Engine["4. Verification & Audit"]
        EnvCheck["env_check.py\n- Python & Java runtime\n- PySpark smoke test"]
        RawVerify["raw_verify.py\n- Archive checksum & integrity\n- PySpark DataFrame read\n- printSchema(), count(), show(5)"]
    end

    subgraph Analytics_Phase["5. January 2024 Spark Analytics"]
        SparkTransform["PySpark DataFrame\nHourly arrivals/departures\nNet-flow proxy"]
    end

    S3 -->|HTTP GET Stream| TripIngest
    GBFS -->|HTTP JSON Fetch| GBFSIngest

    TripIngest -->|Atomic Write| RawTrips
    GBFSIngest -->|Atomic Write| RawGBFS

    RawTrips -->|Inspect| RawVerify
    RawGBFS -->|Inspect| RawVerify
    EnvCheck -->|Validates Cluster/Local| RawVerify

    RawTrips -->|Analyze JC-202401| SparkTransform
```

---

## 3. Storage Hierarchy & Partitioning Layout

All downloaded raw artifacts and real-time snapshots are strictly immutable. Rerunning ingestion pipelines generates a new timestamped partition rather than overwriting historical files:

```
D:\CitiBike-StationPulse/
├── data/
│   ├── raw/
│   │   └── citibike_trips/
│   │       └── ingest_date=YYYY-MM-DD/
│   │           └── run_YYYYMMDDTHHMMSS_ffffffZ/
│   │               ├── JC-202401-citibike-tripdata.csv.zip
│   │               └── manifest.json
│   ├── snapshots/
│   │   └── gbfs/
│   │       └── ingest_date=YYYY-MM-DD/
│   │           └── run_YYYYMMDDTHHMMSS_ffffffZ/
│   │               ├── station_information.json
│   │               ├── station_status.json
│   │               └── manifest.json
│   └── sample/
│       └── README.md
└── logs/
    ├── env_check.txt
    └── raw_verify.txt
```

---

## 4. Key Architectural Guarantees

1. **Byte-Level Immutability**:
   Raw archives are saved exactly as received from official servers. No records are filtered, cleaned, re-encoded, or converted (e.g. Parquet) inside `data/raw/`.
2. **Atomic Writes via Temporary Files**:
   Downloads stream to `.tmp` files. The final destination file only appears once streaming completes and file size matches expectations, preventing partial or corrupt downloads.
3. **Cryptographic Lineage (SHA-256)**:
   Every artifact is hashed using streaming SHA-256. The hash is saved alongside metadata in `manifest.json`.
4. **Isolated Rerun Capability**:
    With the default policy, each ingestion run creates a distinct `run_YYYYMMDDTHHMMSS_ffffffZ` directory and preserves its artifact and manifest. The optional `--skip-existing` policy can skip a valid same-day monthly artifact.
5. **No Secret / Credential Leakage**:
   All loggers pass through a sanitization filter that intercepts auth tokens and sensitive headers. `.gitignore` strictly protects raw datasets and environment files from Git commits.

---

## 5. Checkpoint 5: Medallion Storage & Serving Architecture (Buổi 12)

Mở rộng pipeline từ Checkpoint 4 (đã đóng băng ở `src/pipeline_optimized.py`), Đồ án 5 tách rõ 4 tầng dữ liệu với hợp đồng đầu vào/đầu ra và quy tắc cập nhật tường minh:

```mermaid
flowchart LR
    B["BRONZE (Immutable Raw)\ndata/raw/citibike_trips/\nJC-202401 ZIP + manifest.json\n50,661 rows | 1,883,296 B"] --> S["SILVER (Clean Parquet)\ndata/silver/citibike_trips/\n49,838 rows | 2 files | 2,890,967 B"]
    B --> R["SILVER REJECTED (Parquet)\ndata/silver/citibike_trips_rejected/\n823 rows + reject_reason | 35,701 B"]
    S --> G1["GOLD: gold_hourly_station_flow\nGrain: (station_id, ride_date, ride_hour)\n32,677 rows | 222,537 B"]
    S --> G2["GOLD: gold_daily_station_flow\nGrain: (station_id, ride_date)\n2,636 rows | 19,493 B"]
    S --> G3["GOLD: gold_member_usage\nGrain: (member_casual, day_type)\n4 rows | 2,056 B"]
    G1 --> SV["SERVING (Spark SQL)\nsrc/serving_query.py\nTop 5 thiếu/dư xe, Member vs Casual"]
    G2 --> SV
    G3 --> SV
    GBFS["Future Buổi 13-14\nGBFS Streaming (station_status)"] -.->|"Giữ nguyên Gold contract"| G1
```

### 5.1. Storage Decision (Lựa chọn công nghệ & thiết kế lưu trữ)

| Hạng mục | Quyết định cho Checkpoint 5 | Lý do lựa chọn & đánh đổi |
|---|---|---|
| **Tầng Bronze** | Giữ nguyên `.csv.zip` + `manifest.json` (`SHA-256`) | Bảo toàn dữ liệu gốc bất biến, tiết kiệm chi phí, cho phép rerun/audit lại mọi lúc khi thay đổi rule làm sạch. |
| **Tầng Silver** | **Apache Parquet (`snappy`)**, `unpartitioned` (`coalesce(2)`) | Lưu theo cột (columnar), giữ nguyên kiểu dữ liệu (`Timestamp`, `Date`, `Long`), hỗ trợ column pruning & filter pushdown; giảm **73.90%** dung lượng so với CSV (`2.89 MB` vs `11.08 MB`). |
| **Tầng Gold** | **Apache Parquet (`snappy`)** cho 3 bảng KPI có grain rõ | Tách bảng tổng hợp khỏi Silver để tránh tính lại và chống double count; dung lượng tổng 3 bảng Gold chỉ ~244 KB. |
| **Serving Layer** | **Spark SQL** đọc trực tiếp từ `data/gold/*.parquet` | Phù hợp workload batch analytics quy mô hiện tại (49.8k chuyến), không cần vận hành thêm MongoDB/SQL DB riêng khi chưa có yêu cầu API đồng thời cao. |
| **Partition Key** | **Không partition** cho dataset hiện tại (`49,838` rows); hỗ trợ `--partition-by-date` để benchmark | Partition theo `ride_id` gây thảm họa ~50k file nhỏ. Ngay cả partition theo `ride_date` trên 1 tháng dữ liệu cũng tạo **31 file nhỏ (~103.8 KB/file)** và tăng dung lượng thêm **+327.8 KB** so với unpartitioned (2 file, ~1.45 MB/file). |
| **Rerun / Update Policy** | **Batch snapshot overwrite** có kiểm soát trên thư mục `data/silver/` và `data/gold/` | Không dùng `append` cho cùng snapshot để tránh nhân đôi dữ liệu; lưu ý `overwrite` trên local filesystem không phải giao dịch ACID như Delta/Iceberg, nên được kiểm chứng sau mỗi lần chạy bằng `src/quality_gate_cp5.py --check-rerun`. |

### 5.2. Định hướng mở rộng khi dữ liệu tăng 100x & Cầu nối Buổi 13–14

- **Khi dữ liệu tăng 100x (~5 triệu dòng/tháng hoặc nhiều năm):** Chuyển Silver sang `partitionBy("year", "month")` hoặc `partitionBy("ride_date")` kết hợp compaction (`64–128 MB/file`), và đồng bộ bảng Gold sang hệ quản trị phục vụ truy vấn thấp độ trễ (PostgreSQL/ClickHouse hoặc MongoDB upsert theo composite unique key) thay vì đọc file trực tiếp cho dashboard.
- **Cầu nối Buổi 13–14 (Kafka / Structured Streaming):** Dự án đã có sẵn `src/ingest_gbfs.py` lấy feed `station_information` và `station_status` (`ttl = 60s`). Ở giai đoạn streaming, dữ liệu trạng thái trạm thực tế theo phút từ Kafka sẽ đi qua Spark Structured Streaming và hợp nhất với bảng Gold theo **cùng output contract** (`station_id`, timestamp, departures/arrivals/availability).

---

## 6. Checkpoint 6: End-to-End Integration, Data Contracts & Monitoring (Buổi 14)

Ở Checkpoint 6, toàn bộ các thành phần P1–P5 được tích hợp thành **một pipeline end-to-end chạy bằng một lệnh duy nhất** (`src/run_pipeline.py` hoặc `.\run.ps1`), bổ sung **staging-before-publish**, **kiểm thử 3 cấp (T01–T06)**, **logging cấu trúc không lộ secret**, và **giám sát freshness/chất lượng**.

### 6.1. Sơ đồ kiến trúc End-to-End thực tế (Actual Runtime Flow)

```mermaid
flowchart LR
    SRC["1. Source\nS3 JC-202401 ZIP\n+ station_dimension.csv\n(127 stations)"] -->|"Preflight & Verify\nFail if missing/bad config/corrupt ZIP"| ING["2. Ingest / Bronze\nImmutable raw ZIP + manifest.json\n50,661 rows | SHA-256: d59d149f..."]
    ING -->|"Extract & Validate Schema\nQuarantine bad rows"| SLV["3. Silver (Staging Parquet)\ncitibike_trips (49,838)\n+ citibike_trips_rejected (823)"]
    SLV -->|"Broadcast Join & Aggregate\nFail if dim key duplicate"| GLD["4. Gold (Staging Parquet)\nhourly (32,677) | daily (2,636)\nmember_usage (4)"]
    GLD -->|"Quality Gate (8 checks)\nAbort publish if FAIL"| PUB["5. Atomic Publish\nSwap staging -> data/silver & data/gold\nPreserve prior valid output on fault"]
    PUB -->|"Spark SQL Read-Only\nCollect KPIs & Freshness"| SRV["6. Serve & Monitor\nTop 5 thiếu/dư xe, Member vs Casual\nStructured JSON/Text Run Logs"]
```

### 6.2. Hợp đồng dữ liệu xuyên suốt từng mũi tên (Arrow Data Contracts)

| Chuyển tiếp (Arrow) | Input Contract | Grain & Key | Output Contract | Failure / Error Policy |
| :--- | :--- | :--- | :--- | :--- |
| **Source → Ingest/Verify** | `config/project.example.yaml`, `JC-202401-citibike-tripdata.csv.zip`, `manifest.json`, `station_dimension.csv` | File snapshot `JC-202401` (`SHA-256`, `bytes`) | Verified immutable Bronze path + CSV extracted to temp dir | **Dừng ngay ở `preflight`/`ingest_verify`** (`exit 1`) nếu thiếu file, sai YAML/mode, mismatch `manifest.json`, hoặc `zipfile.testzip()` lỗi. Không chạm output cũ. |
| **Bronze → Silver (Staging)** | CSV 13 cột theo `TRIPS_SCHEMA` | `ride_id` duy nhất (Window dedupe) | `.staging_<run_id>/silver/citibike_trips` (18 cột Parquet) + `citibike_trips_rejected` (9 cột + `reject_reason`) | Bản ghi lỗi (`null_ride_id`, `duplicate_ride_id`, `invalid_timestamp`, `non_positive_duration`, `same_station_under_1min`) **được cách ly**, không làm sập job. |
| **Silver → Gold (Staging)** | Silver Parquet sạch (49,838 dòng) + `station_dimension.csv` (`station_id` unique non-null) | `hourly`: `(station_id, ride_date, ride_hour)`; `daily`: `(station_id, ride_date)`; `member`: `(member_casual, day_type)` | 3 bảng Parquet Snappy trong `.staging_<run_id>/gold/` | **Dừng job (`exit 1`)** nếu `station_dimension.csv` có `station_id` null/trùng (tránh nổ dòng khi join). Null `start/end_station_id` ở Silver bị bỏ qua khi cộng `departures`/`arrivals` nhưng vẫn giữ trong `gold_member_usage`. |
| **Gold (Staging) → Publish** | Staged Silver & Gold Parquet | Đối soát: `Bronze == Accepted + Rejected`, Grain unique 100%, `Member == Silver` | Promote `.staging_<run_id>/silver` & `gold` sang `data/silver/` & `data/gold/` | **Hủy publish (`exit 1`)** và xóa staging nếu bất kỳ check nào trong 8 Quality Gate fails; dữ liệu `data/silver/` & `data/gold/` hợp lệ trước đó được bảo toàn nguyên vẹn. |
| **Publish → Serve & Monitor** | `data/gold/*.parquet` (read-only Spark SQL) | Truy vấn theo `ride_date` hoặc toàn snapshot | Kết quả Top-N trạm thiếu/dư xe, hành vi user, `reports/serving_output_sample.md`, log JSON/text sanitized | Truy vấn lỗi hoặc thiếu bảng Gold → ghi `FAILED` vào log cấu trúc (`failed_stage=serve`) và trả `exit 1`. |

### 6.3. Quyết định kiến trúc: Batch vs Streaming

- **Lựa chọn chính thức cho Checkpoint 6:** **Batch Pipeline (`mode: batch`)** trên snapshot lịch sử Citi Bike theo tháng/ngày (`JC-202401`), thực thi qua PySpark `local[*]`.
- **Lý do kỹ thuật (theo yêu cầu bài toán, không chạy theo số lượng công nghệ):**
  1. Dữ liệu trip chính thức của Citi Bike phát hành theo batch archive hàng tháng (`JC-YYYYMM-citibike-tripdata.csv.zip`), không có stream sự kiện chuyến đi công khai.
  2. Nghiệp vụ điều phối & báo cáo nhu cầu (`gold_daily_station_flow`, `gold_member_usage`) cần độ đúng đắn tuyệt đối, tái lập (idempotent rerun), đối soát chéo 100% — mô hình Batch đáp ứng trực tiếp với độ phức tạp thấp nhất.
  3. **SLA, chi phí và giới hạn:**
     - **SLA mục tiêu:** Hoàn tất E2E batch từ Bronze đến Serving trong `< 30 giây` cho 1 tháng Jersey City (~50k dòng; thực đo hiện tại **~6.64–8.67s**).
     - **Chi phí & vận hành:** Chạy gọn trên 1 máy local (`local[*]`), chi phí hạ tầng bằng 0 (không cần dựng Kafka/ZooKeeper/Delta cluster).
     - **Giới hạn demo:** Không phản ánh tồn xe thời gian thực theo phút (`net_flow` là proxy từ trip hoàn tất); `src/ingest_gbfs.py` hiện giữ vai trò chụp snapshot GBFS rời rạc, và tích hợp Kafka/Structured Streaming là bước mở rộng sau Checkpoint 6.

### 6.4. Logging cấu trúc, Giám sát & An toàn dữ liệu

- **Module logging (`src/common/run_logging.py`):** Mọi lần chạy `src/run_pipeline.py` (kể cả `SUCCESS`, `FAILED` hay `--dry-run`) đều ghi 2 file log chuẩn (`.json` + `.log`) chứa: `run_id`, `timestamp_utc`, `git_commit`, `mode`, `env`, `config`, `input` (path, bytes, SHA-256, `raw_rows`), danh sách `stages` + `duration_sec`, `metrics` (`accepted_rows`, `rejected_rows`, `reject_rate_pct`, `reject_breakdown`, Gold row counts, bytes), và `monitoring` (`job_status`, `serving_query_latency_sec`, `serving_error_rate_pct`, `freshness_min_ride_date`, `freshness_max_ride_date`, `freshness_max_ended_at`).
- **Bảo mật & sanitization:** `sanitize_value()` tự động che mọi key nhạy cảm (`token`, `password`, `api_key`, `secret`, `authorization`), tham số URL, header Bearer, và ẩn tên user hệ điều hành (`C:\Users\<USER>\...`) trước khi lưu log chia sẻ trong `reports/logs/`.
