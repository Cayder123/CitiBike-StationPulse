# Citi Bike StationPulse

StationPulse là dự án học thuật về kỹ thuật dữ liệu dùng **PySpark** và dữ liệu chuyến đi Citi Bike. Pipeline hiện tải archive lịch sử theo tháng, giữ nguyên dữ liệu nguồn trong raw storage, ghi manifest để truy vết và dùng Spark kiểm tra dữ liệu.

## Trạng thái dự án

Dự án hiện đã tích hợp hoàn chỉnh **Checkpoint 6 (End-to-End Integration & Testing)** dựa trên nền tảng P1–P5 trên Windows với Python `3.12.10`, Eclipse Temurin JDK `21.0.13.1 LTS`, PySpark/Spark `3.5.10` (`local[*]`, `HADOOP_HOME=C:\hadoop`).

| Hạng mục | Kết quả đã ghi nhận |
| :--- | :--- |
| Environment | Smoke test `spark.range(1_000_000).count()` PASS (`Python 3.12.10`, `JDK 21.0.13.1`, `PySpark 3.5.10`) |
| Data source | Citi Bike, Jersey City, tháng 01/2024 (`JC-202401`), `1,883,296` bytes, SHA-256 `d59d149f...` |
| End-to-End Pipeline | 1 lệnh (`src/run_pipeline.py` / `.\run.ps1`): Bronze `50,661` → Silver `49,838` + Rejected `823` → Gold 3 bảng → Serving Spark SQL |
| Acceptance Tests (T01–T06) | `src/verify_cp6.py`: **6/6 PASS** (`reports/test-results.csv` & `reports/logs/`) |
| Automated Pytest Suite | `python -m pytest tests -v`: **33/33 PASSED** (Unit/Data, Integration, End-to-End CLI) |
| Final Benchmark (CP6) | `src/benchmark_cp6.py`: Baseline `7.1410s` → Optimized `6.6426s` (**1.08x**, CV 4.06%/7.52%, Parquet `-73.90%` dung lượng) |
| Readiness Status | **`READY`** — 0 open P0/P1 blockers (chi tiết xem [reports/issue-log.md](reports/issue-log.md)) |

Các log và dữ liệu raw trên máy chạy được `.gitignore` loại khỏi Git. Hướng dẫn chạy lại để tái tạo evidence nằm ở phần [Chạy dự án](#chạy-dự-án). Checkpoint 2 tập trung vào ingestion và raw verification; ngoài phạm vi checkpoint, script phân tích net-flow tháng 01/2024 hiện đã được triển khai và có output tái tạo được.

## Phạm vi và cách hiểu chỉ số

Dữ liệu đã xác minh là archive Jersey City tháng 01/2024. Giai đoạn phân tích có thể tổng hợp số chuyến đi và đến theo trạm, theo giờ. Chỉ số dự kiến:

```text
net_flow = số chuyến đến - số chuyến đi
```

Net-flow chỉ là chỉ báo từ luồng chuyến đi, không phải số xe thực tế tại trạm. Dữ liệu này không mô tả đầy đủ điều chuyển xe, sức chứa dock, xe ngừng hoạt động hoặc mọi trường hợp trả xe ngoài trạm. Nhóm cần chốt thêm khoảng thời gian và khu vực nếu muốn kết luận về xu hướng rộng hơn một tháng dữ liệu.

## Kiến trúc

```mermaid
flowchart LR
    A[Citi Bike trip archive] --> B[Trip ingestion]
    B --> C[Raw storage theo ngày và run]
    B --> D[Manifest: nguồn, thời gian, bytes, hash, trạng thái]
    C --> E[ZIP integrity check]
    E --> F[PySpark: schema, count, sample]
    F --> G[PySpark: tổng hợp lượt đi/đến, net-flow theo trạm và giờ]
```

## Cấu trúc repository

```text
.
├── config/project.example.yaml  # Cấu hình mẫu, không chứa secret
├── data/
│   ├── dim_stations/            # Dimension 127 trạm Citi Bike
│   ├── raw/                     # Dữ liệu gốc cục bộ (Bronze), bị gitignore
│   ├── silver/                  # Dữ liệu sạch Parquet & rejected, bị gitignore
│   ├── gold/                    # Các bảng KPI Parquet theo grain, bị gitignore
│   ├── sample/                  # Ghi chú về dữ liệu mẫu
│   └── snapshots/               # GBFS snapshot cục bộ, bị gitignore
├── docs/                        # Kiến trúc, schema, evidence và câu hỏi phân tích
├── logs/                        # Log thực thi cục bộ, bị gitignore
├── metadata/                    # Ghi chú manifest và truy vết
├── reports/                     # Báo cáo CP4/CP5, benchmark CSV, explain plans, slides
├── src/
│   ├── common/                  # Config, hashing, logging, manifest, schemas, Spark bootstrap
│   ├── env_check.py             # Kiểm tra môi trường và Spark smoke test
│   ├── ingest_trips.py          # Tải archive chuyến đi theo tháng
│   ├── ingest_gbfs.py           # Tải GBFS snapshot tùy chọn
│   ├── raw_verify.py            # Kiểm tra ZIP/CSV/JSON bằng Spark
│   ├── analyze_trips.py         # Net-flow theo trạm/giờ cho JC-202401
│   ├── pipeline.py              # Baseline pipeline (CP3/CP4)
│   ├── pipeline_optimized.py    # Pipeline tối ưu hóa (CP4 freeze)
│   ├── storage_pipeline.py      # Pipeline Medallion Bronze -> Silver -> Gold Parquet (CP5)
│   ├── serving_query.py         # Truy vấn nghiệp vụ Spark SQL trên Gold (CP5)
│   ├── quality_gate_cp5.py      # Kiểm tra 5 cổng chất lượng & rerun idempotency (CP5)
│   ├── benchmark_cp5.py         # Benchmark công bằng CSV vs Parquet (CP5)
│   ├── run_pipeline.py          # Entrypoint E2E 1 lệnh + staging an toàn + run log (CP6)
│   ├── verify_cp6.py            # Bộ kiểm thử chấp nhận T01–T06 -> test-results.csv (CP6)
│   └── benchmark_cp6.py         # Benchmark cuối kỳ E2E Baseline vs Optimized (CP6)
├── run.ps1                      # Wrapper PowerShell 1 lệnh cho src/run_pipeline.py
└── tests/                       # Unit, Integration & E2E CLI tests (CP2–CP6)
```

## Yêu cầu

- Windows PowerShell (các ví dụ bên dưới), Git và Python 3.10–3.12.
- JDK 17 hoặc 21; cần `java -version` hoạt động trong terminal.
- PySpark 3.5.x được cài từ `requirements.txt`.
- Trên Windows khi ghi Parquet qua Spark (`storage_pipeline.py`, `benchmark_cp5.py`): cần `HADOOP_HOME` (ví dụ `C:\hadoop`) chứa `bin\winutils.exe` và `bin\hadoop.dll` tương thích Hadoop 3.3.x.
- Chạy Spark local (`local[*]`); không cần dựng Spark cluster.

Phiên bản kiểm chứng gần nhất (Checkpoint 6): Python 3.12.10, Eclipse Temurin JDK 21.0.13.1, PySpark/Spark 3.5.10. Evidence ingestion ban đầu được tạo với Python 3.11.9.

## Cài đặt (Setup & Environment)

```powershell
git clone https://github.com/Cayder123/CitiBike-StationPulse.git
Set-Location .\CitiBike-StationPulse

python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# Tạo file cấu hình cục bộ từ mẫu (không commit .env chứa secret)
Copy-Item .env.example .env
```

Kiến trúc mặc định sử dụng cấu hình không chứa secret trong `config/project.example.yaml` (chế độ `mode: batch`, `shuffle_partitions: 4`, `use_broadcast: true`, `use_cache: true`). Không commit `.env`, API key hoặc raw dataset lớn lên Git.


## Chạy dự án

### 1. Kiểm tra môi trường

```powershell
.\.venv\Scripts\python.exe src/env_check.py --log-file logs/env_check.txt
```

Lệnh in phiên bản Python, Java, PySpark và Spark, sau đó thực hiện smoke test `spark.range(1_000_000).count()`. Exit code 0 cho biết kiểm tra hoàn tất.

### 2. Chạy test

```powershell
.\.venv\Scripts\python.exe -m pytest tests -v
```

### 3. Kiểm tra nguồn và tải trip archive

```powershell
# Kiểm tra URL và metadata, không lưu archive
.\.venv\Scripts\python.exe src/ingest_trips.py --dataset jc --year 2024 --month 1 --dry-run

# Tải archive, tạo manifest và raw partition
.\.venv\Scripts\python.exe src/ingest_trips.py --dataset jc --year 2024 --month 1
```

Mỗi lần ingest thành công tạo một partition riêng theo dạng:

```text
data/raw/citibike_trips/ingest_date=YYYY-MM-DD/run_YYYYMMDDTHHMMSS_ffffffZ[_NN]/
├── JC-YYYYMM-citibike-tripdata.csv.zip
└── manifest.json
```

Mặc định, lần chạy mới không ghi đè run cũ. Tùy chọn `--skip-existing` chỉ bỏ qua dữ liệu khi manifest thành công và tên file, snapshot, kích thước cùng SHA-256 khớp.

### 4. Xác minh raw archive bằng Spark

```powershell
.\.venv\Scripts\python.exe src/raw_verify.py `
  --path "data/raw/citibike_trips/ingest_date=*/run_*/JC-202401-citibike-tripdata.csv.zip" `
  --log-file logs/raw_verify.txt
```

Verifier chọn partition khớp mới nhất, kiểm tra ZIP, đọc các CSV trong archive bằng Spark, in schema, đếm dòng và hiển thị 5 dòng mẫu. Có thể truyền đường dẫn ZIP cụ thể thay wildcard.

### 5. GBFS (tùy chọn)

```powershell
# Tìm các feed được cấu hình, không lưu snapshot
.\.venv\Scripts\python.exe src/ingest_gbfs.py --dry-run

# Tải station_information và station_status
.\.venv\Scripts\python.exe src/ingest_gbfs.py
```

GBFS cung cấp snapshot hiện thời; không dùng một snapshot để suy ra lịch sử số xe tại trạm. Đây là phần mở rộng, không cần để chạy lại checkpoint trip ingestion.

## Evidence của lần chạy đã ghi nhận

- Snapshot: Jersey City, `2024-01`; nguồn tải là [Citi Bike System Data](https://citibikenyc.com/system-data).
- Raw archive: `data/raw/citibike_trips/ingest_date=2026-10-21/run_20261021T014618_890189Z/JC-202401-citibike-tripdata.csv.zip`.
- Kích thước: 1.883.296 byte; số dòng CSV: 50.661.
- SHA-256: `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15`.
- Manifest: cùng thư mục với archive; verifier log: `logs/raw_verify.txt`.
- Commit mã nguồn Checkpoint 2: `505f934d5773590f8fdc4bf57af4c78c9b15074a`.

Manifest lưu `git_commit` tại thời điểm ingest (`b062edc00aedacc48ed6e69d1c6a6fc85887a711`). Không chỉnh sửa manifest cũ để thay đổi lịch sử; nếu cần manifest trỏ đúng commit của lần chạy mới, hãy chạy ingestion từ checkout tương ứng.

Raw archive, snapshot và runtime logs được `.gitignore` loại khỏi Git. Chúng tồn tại trên máy đã chạy pipeline; khi clone repo, hãy chạy lại các lệnh ở trên để tạo evidence cục bộ. Không dùng `git add -f` để thêm dữ liệu raw hoặc log runtime.

## Điều khoản dữ liệu

Tham khảo [Citi Bike System Data](https://citibikenyc.com/system-data) và tuân thủ [Data Sharing Policy](https://citibikenyc.com/data-sharing-policy). Không phân phối bộ dữ liệu như một sản phẩm độc lập, tìm cách nhận diện người dùng hoặc ngụ ý Citi Bike bảo trợ dự án. Ghi Citi Bike là nguồn dữ liệu khi trình bày.

## Giới hạn và bước tiếp theo

- Checkpoint 2 xác minh một lần ingest live; test tự động kiểm tra hành vi chạy lại. Khi chạy ba lần, mặc định mỗi lần tạo partition riêng; không ghi đè raw trước đó.
- Phạm vi phân tích đã chốt: archive Jersey City tháng 01/2024 (`JC-202401`). Chạy Spark aggregation bằng lệnh:

```powershell
.\.venv\Scripts\python.exe src\analyze_trips.py
```

  Kết quả cục bộ được ghi vào `data/processed/citibike_trips/2024-01/`: `hourly_station_flow.csv` (trạm × giờ), `monthly_station_flow.csv` (tổng hợp theo trạm), `hourly_demand_by_day_type.csv` (24 giờ × ngày thường/cuối tuần, trung bình chuyến đi theo ngày) và `station_net_flow_extremes.csv` (10 trạm net-flow cao nhất và thấp nhất). Log nằm tại `logs/analyze_trips.txt`. Các output phân tích và log không được commit; có thể tái tạo từ raw archive.
- Kết quả lần chạy: 50.661 chuyến nguồn; 50.660 có mã trạm đi và 50.494 có mã trạm đến. Bảng tháng có 127 station ID; tổng net-flow là -167 do 167 chuyến không có mã trạm đến. Trung bình ngày thường, giờ 17 cao nhất với 189,48 lượt đi/ngày; giờ 18 kế tiếp với 186,17. Cuối tuần, giờ 15 cao nhất với 110,88 lượt đi/ngày. Trạm có net-flow dương lớn nhất là Grove St PATH (JC115, +698); âm lớn nhất là Brunswick St (JC023, -101). Đây là net-flow của chuyến ghi nhận, không phải tồn kho xe thực tế.
- Archive JC có một số chuyến kết thúc tại các trạm ngoài Jersey City/Hoboken; output giữ nguyên mọi station ID có trong archive thay vì tự loại theo địa lý. Nếu báo cáo chỉ cần phân tích trạm trong NJ, cần lọc trạm theo quy tắc địa lý được xác định rõ.
- GBFS snapshot live không được dùng trong phân tích tháng này; nó không thể thay thế lịch sử và không phải artifact cốt lõi của Checkpoint 2.

Xem [evidence checklist](docs/evidence_checklist.md), [kiến trúc](docs/architecture.md), [data dictionary](docs/data_dictionary.md) và [câu hỏi phân tích](docs/analysis_questions.md) để biết thêm chi tiết.

## Checkpoint 4: Benchmark & Tối Ưu Hóa Pipeline (Buổi 10)

Pipeline được tối ưu hóa hiệu năng theo nguyên tắc **One-Change-At-A-Time** (Slide 13), giải quyết 3 điểm nghẽn (bottlenecks):
1. **Lever 1 (Tuning Shuffle Partitions):** Giảm `spark.sql.shuffle.partitions` từ 200 xuống 4 (khớp số CPU cores), triệt tiêu scheduling overhead của các task nhỏ.
2. **Lever 2 (Broadcast Hash Join):** Áp dụng `broadcast(stations)` cho bảng Dimension 127 trạm (<10 KB), xóa bỏ hoàn toàn Shuffle Exchange của bảng trạm.
3. **Lever 3 (In-Memory Caching):** Gọi `cleaned_trips.cache()` để tái sử dụng dữ liệu sạch trên RAM cho 3 phép gom nhóm độc lập.

### Kết quả Benchmark (reports/benchmark.csv)
- **Baseline (E00):** Median **28.68s** (Mean 29.14s, CV 2.88%)
- **Lever 1: Shuffle=4 (E01):** Median **22.63s** (Nhanh hơn 21.1%)
- **Lever 2: + Broadcast (E02):** Median **21.97s** (Nhanh hơn 23.4%)
- **Lever 3: + Cache (E03 - Full Optimized):** Median **20.04s** (**Nhanh hơn 30.1%**, CV 1.19%)

### Lệnh thực thi & tái tạo kết quả:
```powershell
# 1. Chạy Pipeline tối ưu hóa hoàn chỉnh:
python src/pipeline_optimized.py --partitions 4 --broadcast --cache

# 2. Chạy Benchmark đo lường tự động (3 lần chạy mỗi kịch bản):
python src/benchmark.py --mode all --runs 3

# 3. Kiểm chứng tính đúng đắn (Zero Regression):
python src/verify_correctness.py --baseline output/baseline_csv --after output/preview_csv
```

Xem chi tiết tại [reports/experiment-log.md](reports/experiment-log.md) và [reports/checkpoint4.md](reports/checkpoint4.md).

## Checkpoint 5: Storage & Serving (Buổi 12)

Mở rộng pipeline Checkpoint 4 sang kiến trúc **Bronze → Silver (Parquet) → Gold (Parquet có grain rõ) → Serving (Spark SQL)** trên snapshot `JC-202401`:

- **Bronze:** `data/raw/.../JC-202401-citibike-tripdata.csv.zip` (50,661 dòng, bất biến, SHA-256 `d59d149f...`).
- **Silver (`src/storage_pipeline.py`):** 49,838 dòng sạch dạng Parquet (`snappy`, `coalesce(2)` tránh small-file) và 823 dòng cách ly kèm `reject_reason` tại `data/silver/citibike_trips_rejected/` (`50,661 = 49,838 + 823`).
- **Gold (`src/storage_pipeline.py`):** 3 bảng Parquet có grain và hợp đồng KPI rõ ràng:
  1. `gold_hourly_station_flow` — Grain `(station_id, ride_date, ride_hour)` (32,677 dòng)
  2. `gold_daily_station_flow` — Grain `(station_id, ride_date)` (2,636 dòng)
  3. `gold_member_usage` — Grain `(member_casual, day_type)` (4 dòng)
- **Serving (`src/serving_query.py`):** Spark SQL đọc trực tiếp từ Gold Parquet trả lời các truy vấn điều phối trạm thiếu/dư xe và phân tích hành vi `member` vs `casual`.
- **Benchmark (`src/benchmark_cp5.py`):** Parquet giảm **73.90% dung lượng** so với CSV (`2,890,997 B` vs `11,077,511 B`) và hỗ trợ `ReadSchema` / `PushedFilters` / `PartitionFilters` (khi partition theo ngày).
- **Quality & Rerun (`src/quality_gate_cp5.py`):** 5 cổng kiểm tra (`Bronze→Silver`, `Silver`, `Gold grain & anti-double-count`, `Serving`, `Rerun idempotency`) đạt **PASS 100%**.

### Lệnh chạy tái lập Checkpoint 5

```powershell
# 1. Tạo tầng Silver & Gold Parquet từ Bronze snapshot
.\.venv\Scripts\python.exe src/storage_pipeline.py

# 2. Chạy Quality Gate & kiểm chứng Rerun Idempotency (2 lần chạy khớp 100%)
.\.venv\Scripts\python.exe src/quality_gate_cp5.py --check-rerun --date 2024-01-15 --output-md reports/quality_report_cp5.md

# 3. Chạy Serving Layer (Spark SQL trên Gold Parquet)
.\.venv\Scripts\python.exe src/serving_query.py --date 2024-01-15 --output-md reports/serving_output_sample.md

# 4. Chạy Benchmark công bằng CSV vs Parquet vs Partitioned Parquet (5 lượt luân phiên)
.\.venv\Scripts\python.exe src/benchmark_cp5.py --runs 5

# 5. Chạy toàn bộ unit test & integration test
.\.venv\Scripts\python.exe -m pytest tests -v
```

Xem báo cáo đầy đủ tại [reports/checkpoint5.md](reports/checkpoint5.md), [reports/quality_report_cp5.md](reports/quality_report_cp5.md), [reports/serving_output_sample.md](reports/serving_output_sample.md) và bộ 6 slide tại [reports/Slide_Thuyet_Trinh_DoAn5_Checkpoint5.pdf](reports/Slide_Thuyet_Trinh_DoAn5_Checkpoint5.pdf).

## Checkpoint 6: Tích Hợp End-to-End & Kiểm Thử Hệ Thống (Buổi 14)

### 1. Chạy toàn bộ hệ thống bằng 1 lệnh duy nhất (`Run & Verify`)

```powershell
# Kiểm tra cấu hình, Bronze ZIP & manifest (không ghi đè output)
.\.venv\Scripts\python.exe src/run_pipeline.py --dry-run

# Chạy end-to-end đầy đủ: Bronze -> Silver (staging) -> Gold (staging) -> Quality Gate -> Publish -> Serving SQL
.\.venv\Scripts\python.exe src/run_pipeline.py --serving-output-md reports/serving_output_sample.md --log-dir reports/logs --log-stem e2e_jc202401

# Hoặc dùng PowerShell wrapper:
.\run.ps1 --serving-output-md reports/serving_output_sample.md
```

> Nếu máy mới clone chưa có sẵn raw snapshot `JC-202401`, thêm cờ `--ingest` (hoặc chạy `src/ingest_trips.py --dataset jc --year 2024 --month 1`) trước khi chạy pipeline.

### 2. Chạy toàn bộ kiểm thử & benchmark Checkpoint 6

```powershell
# 1. Chạy bộ test 3 cấp độ (Unit/Data, Integration, End-to-End CLI: 33 tests)
.\.venv\Scripts\python.exe -m pytest tests -v

# 2. Chạy kiểm thử chấp nhận bắt buộc T01–T06 -> xuất reports/test-results.csv & sanitized logs
.\.venv\Scripts\python.exe src/verify_cp6.py

# 3. Chạy Benchmark cuối kỳ E2E (1 warm-up + 3 lượt luân phiên) -> xuất reports/benchmark_cp6.csv
.\.venv\Scripts\python.exe src/benchmark_cp6.py --runs 3
```

### 3. Giới hạn & Khôi phục (Limitations & Recovery)

- **Phạm vi & kiến trúc Batch:** Pipeline vận hành ở chế độ `batch` trên snapshot tháng `JC-202401` (`49,838` chuyến hợp lệ). `net_flow` là chỉ báo luồng chuyến đi, không phản ánh tồn kho xe thực tế hay điều chuyển xe; một số chuyến đi qua trạm ngoài Jersey City/Hoboken chưa nằm trong `station_dimension.csv` (127 trạm) nên giữ `station_name = NULL` sau left join.
- **Bảo toàn dữ liệu khi lỗi & phục hồi:** `src/run_pipeline.py` ghi và kiểm tra chất lượng trong thư mục `.staging_<run_id>/` trước khi swap vào `data/silver/` và `data/gold/`. Nếu thiếu input hoặc sai cấu hình, job trả exit code `1`, ghi `status=FAILED` vào log cấu trúc và không làm hỏng dữ liệu sạch cũ. Để khôi phục, sửa cấu hình/input hợp lệ và chạy lại `src/run_pipeline.py` (đã kiểm chứng qua `T05` & `T06`).
- **Tài liệu bàn giao Checkpoint 6:** [reports/checkpoint6.md](reports/checkpoint6.md) • [reports/test-results.csv](reports/test-results.csv) • [reports/benchmark_cp6.csv](reports/benchmark_cp6.csv) • [reports/issue-log.md](reports/issue-log.md) • [reports/checkpoint6.pptx](reports/checkpoint6.pptx).
