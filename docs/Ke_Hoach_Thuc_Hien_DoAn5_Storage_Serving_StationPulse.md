# KẾ HOẠCH THỰC HIỆN ĐỒ ÁN 5 (CHECKPOINT 5): STORAGE & SERVING — CITIBIKE STATIONPULSE

- **Dự án:** CitiBike-StationPulse
- **Repository GitHub:** https://github.com/Cayder123/CitiBike-StationPulse
- **Học phần:** Dữ Liệu Lớn (Big Data) — Buổi 12 • Checkpoint 5 (180 phút Workshop)
- **Mốc kế thừa (Freeze từ Checkpoint 4):** Tag `checkpoint-4` (`64fd2db`) & Commit mới nhất trên `origin/main` (`385bd48`)
- **Quy mô nhóm:** 3 Developers (Dev 1, Dev 2, Dev 3)

---

## PHẦN 1: PHƯƠNG THỨC ĐỒNG BỘ DỰ ÁN VỚI GITHUB HIỆN TẠI

### 1.1. Trạng thái đồng bộ hiện tại
Repository local tại `d:\CitiBike-StationPulse` đã được đồng bộ (`git pull --ff-only origin main`) lên đúng commit mới nhất của `origin/main` là **`385bd48`** (`fix(windows): resolve unicode encoding error and add java/pyspark bootstrap`), trạng thái working tree sạch (`clean — nothing to commit`).

Các thành phần đã có sẵn từ Checkpoint 4 để kế thừa trực tiếp:
- **Raw Bronze Snapshot:** `data/raw/citibike_trips/ingest_date=*/run_*/JC-202401-citibike-tripdata.csv.zip` + `manifest.json` (50.661 dòng raw, 1.883.296 bytes).
- **Dimension Stations:** `data/dim_stations/station_dimension.csv` (127 trạm).
- **Schema dùng chung:** `src/common/schemas.py` (`TRIPS_SCHEMA`, `STATIONS_SCHEMA`, `build_station_dimension`).
- **Pipeline tối ưu CP4:** `src/pipeline_optimized.py` (đã có UTF-8 console fix cho Windows, tự động trỏ `PYSPARK_PYTHON` vào `.venv`, tự tìm `JAVA_HOME`, `shuffle.partitions=4`, `broadcast(stations)`, `cleaned_trips.cache()`, ra **49.838 dòng clean**).
- **Benchmark & Correctness mẫu:** `src/benchmark.py`, `src/quality_report.py`, `src/verify_correctness.py`.

---

### 1.2. Quy trình đồng bộ bắt buộc cho cả 3 Dev trước khi code Đồ án 5

Mỗi thành viên (Dev 1, Dev 2, Dev 3) thực hiện đúng các lệnh PowerShell sau trên máy cá nhân:

#### Bước 1: Kéo code mới nhất từ `origin/main` và kiểm tra trạng thái
```powershell
cd D:\CitiBike-StationPulse   # Hoặc thư mục clone của bạn
git fetch origin --tags
git checkout main
git pull --ff-only origin main
git status
git log -n 3 --oneline
```
> **Kết quả mong đợi:** `HEAD` đứng tại `385bd48` (hoặc commit mới hơn đã merge), `nothing to commit, working tree clean`.

#### Bước 2: Tạo nhánh riêng theo đúng vai trò (tuân thủ `CONTRIBUTING.md`)
**Tuyệt đối không commit trực tiếp lên `main`.** Mỗi Dev tạo nhánh từ `main` mới nhất:
- **Dev 1:** `git checkout -b feat/cp5-storage-silver-gold`
- **Dev 2:** `git checkout -b feat/cp5-serving-quality-rerun`
- **Dev 3:** `git checkout -b feat/cp5-benchmark-plan-docs`

#### Bước 3: Kiểm tra môi trường & dữ liệu nền trước khi bắt đầu
```powershell
.\.venv\Scripts\python.exe src/env_check.py
.\.venv\Scripts\python.exe -m pytest tests -v
```
Nếu máy chưa có dữ liệu Bronze `JC-202401`, chạy lại lệnh ingest (không commit raw lên Git):
```powershell
.\.venv\Scripts\python.exe src/ingest_trips.py --dataset jc --year 2024 --month 1 --skip-existing
```

#### Bước 4: Quy tắc đồng bộ trong lúc làm việc & tránh Merge Conflict
1. **Cập nhật khi có PR mới được merge vào `main`:**
   ```powershell
   git fetch origin
   git merge origin/main
   ```
2. **Phân quyền sở hữu file (File Ownership):** Không sửa file của Dev khác nếu chưa trao đổi.
3. **Shared Files Policy:** Các file dùng chung gồm `src/common/schemas.py`, `requirements.txt`, `README.md`, `config/project.example.yaml` — chỉ chỉnh sửa khi thống nhất chung (ưu tiên Dev 1 quản lý `schemas.py`, Dev 3 quản lý `README.md`).
4. **Cấm commit file rác/dữ liệu lớn:** Không bao giờ dùng `git add -f` cho `data/raw/**`, `data/silver/**`, `data/gold/**`, `data/benchmark_tmp/**`, `logs/**`, `.venv/`. (Lưu ý kiểm tra `.gitignore` đã chặn `data/silver/`, `data/gold/`, `data/benchmark_tmp/` chưa — Dev 1 bổ sung vào `.gitignore` ở PR đầu tiên).

---

## PHẦN 2: KIẾN TRÚC TỔNG THỂ ĐỒ ÁN 5 CHO CITIBIKE STATIONPULSE

Dựa trên yêu cầu Buổi 12 (Slide 501–531 & Brief Đồ án 5), nhóm thống nhất kiến trúc 4 tầng rõ ràng:

```mermaid
flowchart LR
    B["BRONZE (Immutable Raw)\nJC-202401 ZIP + manifest.json\n50.661 dòng"] --> S["SILVER (Clean Parquet)\ndata/silver/citibike_trips/\n49.838 dòng | Schema + Dedupe"]
    B --> R["SILVER REJECTED\ndata/silver/citibike_trips_rejected/\n823 dòng + reject_reason"]
    S --> G["GOLD (Business KPI Parquet)\n1. gold_hourly_station_flow\n2. gold_daily_station_flow\n3. gold_member_usage"]
    G --> SV["SERVING (Spark SQL)\nsrc/serving_query.py\nTop 5 trạm thiếu/dư xe\nMember vs Casual"]
```

### Quy ước bắt buộc toàn nhóm phải thống nhất từ đầu:
- **Định dạng lưu trữ:**
  - **Bronze:** Giữ nguyên `.csv.zip` + `manifest.json` (bất biến, không ghi đè).
  - **Silver:** **Parquet** (codec `snappy`), lưu ở `data/silver/citibike_trips/` (và bản rejected ở `data/silver/citibike_trips_rejected/`).
  - **Gold:** **Parquet** (codec `snappy`), lưu ở `data/gold/<table_name>/`.
- **Chiến lược Partitioning:**
  - Dữ liệu `JC-202401` có 49.838 dòng (~2 MB). Nếu partition theo `ride_id` sẽ tạo hàng chục nghìn thư mục/file nhỏ (**small-file problem**).
  - **Quyết định thiết kế:** Bản Silver chính lưu **unpartitioned** (hoặc `coalesce(1..4)` hợp lý) vì dữ liệu nhỏ, tránh overhead mở nhiều file; đồng thời hỗ trợ tùy chọn `--partition-by ride_date` để Dev 3 chạy benchmark so sánh thực nghiệm giữa `CSV` vs `Parquet` vs `Partitioned Parquet`.
- **Chính sách Rerun (Idempotency):**
  - Batch snapshot `JC-202401` dùng mode `overwrite` có kiểm soát đối với thư mục output `data/silver/` và `data/gold/` do nhóm sở hữu, tuyệt đối không `append` gây nhân đôi và không động vào `data/raw/`.

---

## PHẦN 3: PHÂN CÔNG NHIỆM VỤ CHI TIẾT CHO 3 DEV

Thứ tự phụ thuộc logic: **Dev 1 (Storage Silver/Gold) → Dev 2 (Serving + Quality/Rerun) & Dev 3 (Benchmark + Explain + Slide/Report)** có thể làm song song ngay sau khi Dev 1 chốt schema & đường dẫn output ở Bước 1.

---

### 👨‍💻 DEV 1: KIẾN TRÚC LƯU TRỮ & PIPELINE BRONZE → SILVER → GOLD

- **Nhánh Git:** `feat/cp5-storage-silver-gold`
- **File sở hữu:**
  - `.gitignore` (bổ sung chặn `data/silver/**`, `data/gold/**`, `data/benchmark_tmp/**`)
  - `src/common/schemas.py` (bổ sung contract schema cho Silver & Gold nếu cần)
  - `src/storage_pipeline.py` *(file mới, kế thừa cấu trúc Windows/Spark bootstrap từ `src/pipeline_optimized.py`)*
  - `docs/architecture.md` (cập nhật sơ đồ 4 tầng Bronze–Silver–Gold–Serving & Storage Decision)
  - `docs/data_dictionary.md` (mô tả schema, null policy, grain, KPI contract của Silver & Gold)

#### Danh sách công việc chi tiết từng bước:
1. **Cập nhật `.gitignore`:**
   - Thêm `data/silver/`, `data/gold/`, `data/benchmark_tmp/` để đảm bảo không ai lỡ push file Parquet lên GitHub.
2. **Xây dựng tầng Silver (`src/storage_pipeline.py`):**
   - Đọc raw từ partition mới nhất trong `data/raw/citibike_trips/ingest_date=*/run_*/JC-202401-citibike-tripdata.csv.zip` (giải nén tạm như `pipeline_optimized.py`, **tuyệt đối không sửa file gốc**).
   - Chuẩn hóa cột:
     - Cast `started_at`, `ended_at` sang `TimestampType`.
     - Tạo cột dẫn xuất: `ride_date = to_date(started_at)`, `ride_hour = hour(started_at)`, `duration_sec = unix_timestamp(ended_at) - unix_timestamp(started_at)`.
   - Phân loại **Accepted vs Rejected**:
     - Điều kiện hợp lệ (`is_valid`): `ride_id IS NOT NULL`, `started_at IS NOT NULL`, `ended_at IS NOT NULL`, `ended_at > started_at`, và **dedupe theo `ride_id`** (`dropDuplicates(["ride_id"])`).
     - Các dòng không đạt gắn cột `reject_reason` (ví dụ: `null_ride_id`, `invalid_timestamp`, `non_positive_duration`, `duplicate_ride_id`) và ghi ra `data/silver/citibike_trips_rejected/` (Parquet).
   - Ghi dữ liệu sạch ra `data/silver/citibike_trips/` dạng **Parquet** (`mode("overwrite")`).
   - Hỗ trợ flag CLI `--partition-by-date` (mặc định tắt để tránh small files trên 49k dòng; khi bật sẽ `partitionBy("ride_date")` phục vụ benchmark/so sánh).
3. **Xây dựng tầng Gold (`src/storage_pipeline.py`):**
   - Đọc từ `data/silver/citibike_trips/` (hoặc DataFrame Silver đã kiểm chứng) và join `broadcast(stations)` từ `data/dim_stations/station_dimension.csv` (lưu ý chỉ lấy thông tin tên trạm/tọa độ, **không làm nổ dòng**).
   - Tạo **3 bảng Gold** lưu Parquet tại `data/gold/` với **Grain & KPI Contract** rõ ràng:
     1. `data/gold/gold_hourly_station_flow/`:
        - **Grain:** `(station_id, ride_date, ride_hour)` — mỗi dòng là 1 trạm trong 1 giờ của 1 ngày.
        - **KPI:** `departures`, `arrivals`, `net_flow = arrivals - departures`, `avg_duration_sec`.
     2. `data/gold/gold_daily_station_flow/`:
        - **Grain:** `(station_id, ride_date)` — mỗi dòng là 1 trạm trong 1 ngày.
        - **KPI:** `departures`, `arrivals`, `net_flow = arrivals - departures`.
     3. `data/gold/gold_member_usage/`:
        - **Grain:** `(member_casual, day_type)` (`weekday` vs `weekend`).
        - **KPI:** `total_trips`, `avg_duration_sec`.
4. **Xuất Evidence kiến trúc & dữ liệu:**
   - In `printSchema()`, `count()`, 5 dòng mẫu (`show(5)`) của Silver và 3 bảng Gold.
   - Ghi rõ **Storage Decision** (theo mục 6 Brief Đồ án 5) vào `docs/architecture.md`: Workload, lựa chọn Parquet + Spark SQL, lý do, quyết định partition key & giải pháp chống small-file.

#### Tiêu chí hoàn thành (Definition of Done của Dev 1):
- Chạy `python src/storage_pipeline.py` thành công, tạo đủ `data/silver/` và `data/gold/` dạng Parquet.
- Tổng `accepted + rejected == 50.661` (khớp raw).
- Có đầy đủ `docs/architecture.md` và `docs/data_dictionary.md` ghi rõ grain, công thức KPI và null policy.

---

### 👨‍💻 DEV 2: SERVING LAYER, QUALITY GATE & RERUN IDEMPOTENCY

- **Nhánh Git:** `feat/cp5-serving-quality-rerun`
- **File sở hữu:**
  - `src/serving_query.py` *(file mới)*
  - `src/quality_gate_cp5.py` *(file mới, kế thừa ý tưởng từ `src/quality_report.py` và `src/verify_correctness.py`)*
  - `tests/test_cp5_storage_serving.py` *(file mới)*
  - `reports/quality_report_cp5.md` *(evidence đối soát)*
  - `reports/serving_output_sample.md` *(kết quả truy vấn nghiệp vụ mẫu)*

#### Danh sách công việc chi tiết từng bước:
1. **Xây dựng Serving Layer chạy thật (`src/serving_query.py`):**
   - Dùng **Spark SQL** đọc trực tiếp từ các bảng Gold Parquet (`data/gold/...`), đăng ký temp view (`gold_hourly_station_flow`, `gold_daily_station_flow`, `gold_member_usage`).
   - Triển khai tối thiểu **2 truy vấn nghiệp vụ có người dùng rõ ràng** (ví dụ Đội điều phối xe Citi Bike):
     - **Query 1 (Điều phối xe theo ngày):** *Top 5 trạm thiếu xe nhiều nhất (`net_flow` âm sâu nhất) và Top 5 trạm dư xe nhiều nhất (`net_flow` dương cao nhất) trong một ngày cụ thể (vd `--date 2024-01-15` hoặc toàn tháng `2024-01`).*
     - **Query 2 (Phân tích hành vi người dùng):** *So sánh tổng số chuyến đi (`total_trips`), tỷ trọng (%) và thời lượng trung bình (`avg_duration_sec`) giữa `member` và `casual` theo `weekday` vs `weekend`.*
   - Output của `serving_query.py` khi chạy phải in rõ:
     - Tên truy vấn, điều kiện filter (`--date` / snapshot `JC-202401`), đơn vị đo (`trips`, `seconds`, `net_flow`), timestamp lúc chạy.
     - Bảng kết quả rõ ràng và lưu bản mẫu vào `reports/serving_output_sample.md`.
2. **Xây dựng Quality Gate toàn diện (`src/quality_gate_cp5.py`):**
   - Tự động kiểm tra 5 cổng chất lượng theo mục 5 Brief Đồ án 5:
     1. **Input Reconciliation:** Đếm `Bronze` (từ raw ZIP) == `Silver Accepted` + `Silver Rejected`. Ghi rõ số dòng bị loại theo từng `reject_reason`.
     2. **Silver Gate:** Kiểm tra `ride_id` không null, `ride_id` **unique 100%** (`count == distinct`), `ended_at > started_at`, đúng schema Parquet.
     3. **Gold Gate (Chống Double Count):**
        - Kiểm tra **Grain uniqueness** trên cả 3 bảng Gold (tổng số dòng == số lượng khóa grain duy nhất).
        - Đối chiếu tổng KPI khớp Silver: `SUM(total_trips)` của `gold_member_usage` == `count(Silver)`; tổng `departures` của `gold_daily_station_flow` == số dòng Silver có `start_station_id IS NOT NULL`; tổng `arrivals` == số dòng Silver có `end_station_id IS NOT NULL` (giải thích rõ sự chênh lệch `49.837` vs `49.671` từ CP4 nếu có null station).
     4. **Serving Gate:** Chạy logic tương đương Query 1 & Query 2 và khẳng định kết quả khớp 100% với dữ liệu trong bảng Gold.
   - Xuất báo cáo tự động ra `reports/quality_report_cp5.md` (có bảng số liệu đối soát + trạng thái `PASS/FAIL`).
3. **Kiểm chứng Rerun Idempotency:**
   - Thêm chế độ `--check-rerun` trong `src/quality_gate_cp5.py` (hoặc script test):
     - Snapshot trạng thái bảng Silver & Gold sau Run 1 (row count, tổng KPI, checksum/sorted values).
     - Chạy lại `src/storage_pipeline.py` lần 2 trên cùng snapshot `JC-202401`.
     - So sánh logic giữa Run 1 và Run 2: khẳng định **không nhân đôi dòng, KPI giống hệt 100%, SHA-256 file raw Bronze không đổi**.
     - Ghi bằng chứng rerun vào `reports/quality_report_cp5.md`.
4. **Viết Test tự động (`tests/test_cp5_storage_serving.py`):**
   - Test unit/integration cho: dedupe & reject logic tầng Silver, grain uniqueness tầng Gold, tổng KPI không double-count, và Serving SQL trả đúng kết quả trên dữ liệu mẫu nhỏ (không phụ thuộc mạng).

#### Tiêu chí hoàn thành (Definition of Done của Dev 2):
- `python src/serving_query.py --date 2024-01-15` chạy ra kết quả đẹp, có đơn vị, filter, timestamp.
- `python src/quality_gate_cp5.py --check-rerun` đạt `PASS` toàn bộ 5 mục và xuất `reports/quality_report_cp5.md`.
- `python -m pytest tests -v` pass 100%.

---

### 👨‍💻 DEV 3: BENCHMARK CÔNG BẰNG (CSV VS PARQUET), EXECUTION PLAN & BÁO CÁO / SLIDE

- **Nhánh Git:** `feat/cp5-benchmark-plan-docs`
- **File sở hữu:**
  - `src/benchmark_cp5.py` *(file mới, kế thừa cấu trúc thống kê median/mean/CV% và subprocess isolation từ `src/benchmark.py`)*
  - `reports/benchmark_cp5.csv` *(log đo thật từng lần chạy)*
  - `reports/explain_cp5_csv.txt` & `reports/explain_cp5_parquet.txt` (và `explain_cp5_parquet_part.txt` nếu chạy thêm partitioned)
  - `reports/checkpoint5.md` *(Báo cáo nộp Checkpoint 5 theo mẫu mục 10 Brief)*
  - `README.md` *(cập nhật hướng dẫn setup, version, lệnh chạy CP5)*
  - Bộ **6 Slide thuyết trình** (file `.pptx` hoặc `.pdf` để trong `reports/`)

#### Danh sách công việc chi tiết từng bước:
1. **Xây dựng Benchmark Protocol Công Bằng (`src/benchmark_cp5.py`):**
   - **Bước 1 — Prepare:** Đọc cùng tập dữ liệu Silver sạch (`data/silver/citibike_trips/`, 49.838 dòng) và ghi ra các thư mục benchmark độc lập (dưới `data/benchmark_tmp/`):
     - `csv/`: Ghi dạng CSV (`header=True`).
     - `parquet/`: Ghi dạng Parquet (`compression="snappy"`).
     - `parquet_partitioned/` *(tùy chọn khuyến khích)*: Ghi dạng Parquet `partitionBy("ride_date")`.
   - **Bước 2 — Cố định môi trường & truy vấn đại diện:**
     - Cùng Spark config: `local[*]`, `spark.sql.shuffle.partitions=4`.
     - Cùng truy vấn đại diện (chọn truy vấn có **column pruning** và **filter pushdown** để thấy sự khác biệt thực tế giữa CSV và Parquet):
       - Ví dụ: Đọc dataset → lọc `ride_date == '2024-01-15'` → chọn `start_station_id`, `member_casual`, `duration_sec` → `groupBy("start_station_id", "member_casual").count().collect()`.
   - **Bước 3 — Warm-up & Luân phiên đo (Alternating Runs):**
     - Chạy **1 lần Warm-up** cho mỗi định dạng (không ghi vào kết quả).
     - Chạy **tối thiểu 3 lần** (khuyến khích 3–5 lần) theo thứ tự **luân phiên**:
       - Lượt 1: `CSV` → `Parquet` → `Parquet_Part`
       - Lượt 2: `Parquet` → `Parquet_Part` → `CSV`
       - Lượt 3: `Parquet_Part` → `CSV` → `Parquet`
     - **Không dùng `.cache()`** cho bất kỳ phương án nào để đảm bảo công bằng I/O.
   - **Bước 4 — Thu thập số liệu & Xuất CSV log:**
     - Đếm số lượng data files (`.csv` / `.parquet`, bỏ qua `_SUCCESS`), tổng **bytes** thực tế trên ổ đĩa, kích thước file trung bình.
     - Tính **Median (s)**, **Run 1/2/3 (s)**, **Storage saving (%)** = `(bytes_CSV - bytes_Parquet) / bytes_CSV * 100`, **Speedup** = `median_CSV / median_Parquet`.
     - Ghi toàn bộ ra `reports/benchmark_cp5.csv`.
     - *Lưu ý quan trọng:* Nếu `Speedup < 1` (do dữ liệu 49k dòng quá nhỏ hoặc OS cache trên Windows `local[*]`), **tuyệt đối không sửa số liệu** — dùng Execution Plan và kích thước dữ liệu để giải thích trung thực.
2. **Thu thập & Phân tích Execution Plan:**
   - Chạy `df.explain("formatted")` cho cùng truy vấn đại diện trên CSV, Parquet và Partitioned Parquet, lưu vào `reports/explain_cp5_csv.txt`, `reports/explain_cp5_parquet.txt` (và `reports/explain_cp5_parquet_part.txt`).
   - Đọc và đánh dấu 3 phần bắt buộc để đưa vào báo cáo & slide:
     - `ReadSchema`: Parquet chỉ đọc đúng các cột cần thiết (Column Pruning), CSV đọc/parse nhiều hơn.
     - `PartitionFilters`: Có xuất hiện khi dùng `partitionBy("ride_date")` hay không.
     - `PushedFilters`: Điều kiện lọc được đẩy xuống Parquet reader.
3. **Hoàn thiện Báo cáo, README & 6 Slide Pitch:**
   - Viết `reports/checkpoint5.md` theo đúng **Mẫu nộp Checkpoint 5 (Mục 10 Brief)**:
     - Thông tin nhóm, commit ID, snapshot `JC-202401`.
     - Bảng Storage Decision, cây thư mục/schema/grain Bronze–Silver–Gold.
     - Kết quả Serving query, bảng Benchmark (bytes, files, run 1/2/3, median, saving %, speedup), phân tích Execution Plan và giới hạn `local[*]`.
     - Kết quả Quality/Rerun từ Dev 2.
     - **Mục chuẩn bị Buổi 13:** Mô tả nguồn event streaming tiềm năng của dự án là **GBFS `station_status` & `station_information`** (đã có `src/ingest_gbfs.py` từ Checkpoint 2), yêu cầu latency (vd cập nhật trạng thái trạm mỗi 60 giây), và tầng đích dự kiến (Kafka → Spark Structured Streaming → Silver/Gold serving).
   - Cập nhật `README.md` phần Checkpoint 5: phiên bản Python/Java/PySpark, các lệnh chạy tái lập từ đầu (`storage_pipeline.py` → `quality_gate_cp5.py` → `serving_query.py` → `benchmark_cp5.py`).
   - Soạn **6 Slide thuyết trình** (căn đúng 6 phút: 3 phút kiến trúc/grain/partition + 2 phút demo/benchmark/quality + 1 phút phản biện & Buổi 13).

#### Tiêu chí hoàn thành (Definition of Done của Dev 3):
- `reports/benchmark_cp5.csv` có số liệu đo thật ≥ 3 lần mỗi phương án, có bytes & file count.
- Có đầy đủ file `reports/explain_cp5_*.txt`.
- `reports/checkpoint5.md` và `README.md` đầy đủ, tái lập được, có 6 slide sẵn sàng demo.

---

## PHẦN 4: LỘ TRÌNH TÍCH HỢP & CHECKLIST NGHIỆM THU TRƯỚC GIỜ DEMO

### 4.1. Thứ tự ghép code (Integration Order)
1. **Mốc 1 (Dev 1):** Mở PR `feat/cp5-storage-silver-gold` → Merge vào `main` trước để Dev 2 & Dev 3 có cấu trúc thư mục `data/silver/` và `data/gold/` chuẩn.
2. **Mốc 2 (Dev 2 & Dev 3 song song):**
   - Pull `main` về nhánh của mình (`git merge origin/main`).
   - Dev 2 hoàn thiện Serving + Quality Gate + Rerun + Tests → Mở PR `feat/cp5-serving-quality-rerun` → Merge vào `main`.
   - Dev 3 chạy Benchmark thật trên dữ liệu Silver từ Dev 1, lấy kết quả Quality/Serving từ Dev 2 đưa vào `reports/checkpoint5.md` & 6 Slide → Mở PR `feat/cp5-benchmark-plan-docs` → Merge vào `main`.
3. **Mốc 3 (Cả nhóm chốt Checkpoint 5):**
   - Pull `main` sạch trên 1 máy demo, chạy end-to-end theo đúng `README.md`:
     ```powershell
     .\.venv\Scripts\python.exe src/storage_pipeline.py
     .\.venv\Scripts\python.exe src/quality_gate_cp5.py --check-rerun
     .\.venv\Scripts\python.exe src/serving_query.py --date 2024-01-15
     .\.venv\Scripts\python.exe src/benchmark_cp5.py --runs 3
     .\.venv\Scripts\python.exe -m pytest tests -v
     ```
   - Kiểm tra `git status` không lọt raw/parquet/log vào repo, commit cuối và tạo tag:
     ```powershell
     git tag -a checkpoint-5 -m "Checkpoint 5: Storage & Serving complete"
     git push origin main --tags
     ```

### 4.2. Bộ 5 câu hỏi phản biện nhóm phải chuẩn bị sẵn câu trả lời
1. **Tại sao không lưu toàn bộ dữ liệu ở một database duy nhất?**
   - Tách Bronze (lưu nguyên bản chi phí rẻ, truy vết/khôi phục khi sai logic) → Silver (Parquet columnar chuẩn hóa dùng chung cho nhiều bài toán phân tích) → Gold/Serving (bảng tổng hợp nhỏ, phản hồi nhanh cho người dùng cuối).
2. **Vì sao không partition theo `ride_id` (hoặc `station_id`), mà cân nhắc `ride_date` hoặc không partition?**
   - `ride_id` có cardinality quá cao (~50k giá trị khác nhau) → tạo hàng chục nghìn thư mục/file nhỏ (**small-file problem**), tốn metadata & thời gian mở file. Với 49.838 dòng (~2 MB), không partition hoặc chỉ partition theo ngày khi dữ liệu lớn (nhiều tháng/năm) là tối ưu nhất.
3. **Nếu dữ liệu tăng 100 lần (~5 triệu dòng/tháng hoặc nhiều năm) thì layout thay đổi thế nào?**
   - Bắt buộc chuyển sang partition theo `year/month` (hoặc `ride_date`), dùng `coalesce`/`repartition` kiểm soát kích thước file mục tiêu (~64–128 MB/file), và tách tầng Serving sang DB chuyên dụng (như PostgreSQL/MongoDB/ClickHouse) thay vì đọc file trực tiếp cho dashboard.
4. **Làm sao biết Gold không bị double count?**
   - Silver đã dedupe theo `ride_id`; join với `station_dimension` theo `station_id` duy nhất (127 trạm); và `quality_gate_cp5.py` kiểm tra tự động grain uniqueness + đối soát tổng số chuyến `SUM(total_trips) == count(Silver)`.
5. **Chạy lại pipeline hai lần trên cùng snapshot có thay đổi kết quả không?**
   - Không. Bronze bất biến; Silver và Gold dùng `overwrite` trên thư mục output riêng theo batch snapshot, nên kết quả logic giữa Run 1 và Run 2 giống nhau 100% (đã kiểm chứng bằng `--check-rerun`).
