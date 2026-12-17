# BÁO CÁO CHECKPOINT 6: TÍCH HỢP & KIỂM THỬ HỆ THỐNG — CITIBIKE STATIONPULSE

- **Nhóm thực hiện:** Nhóm 11 (Lê Văn Sĩ, Đinh Thiện Bản, Hồ Thị Quỳnh Uyên, Hà Thị Ngọc, Phan Phước Doanh)
- **Đề tài:** CitiBike-StationPulse — Pipeline Phân Tích Nhu Cầu & Mất Cân Bằng Xe Trạm Citi Bike Bằng PySpark
- **Học phần:** Dữ Liệu Lớn (Big Data) — Buổi 14 • Đồ án 6 (Checkpoint 6)
- **Repository GitHub:** https://github.com/Cayder123/CitiBike-StationPulse
- **Mốc đồng bộ nền (origin/main):** Commit `657c09a` (Checkpoint 5 Storage & Serving)
- **Môi trường thực thi xác thực:** Windows 11, Python `3.12.10`, OpenJDK `21.0.13.1 LTS`, PySpark/Spark `3.5.10` (`local[*]`, `HADOOP_HOME=C:\hadoop`)
- **Trạng thái nghiệm thu thử:** **`READY`** *(E2E chạy 1 lệnh, T01–T06 PASS 6/6, Pytest PASS 33/33, 0 open P0/P1 blockers)*

---

## 1. Kiến Trúc End-to-End & Quyết Định Batch vs Streaming

Hệ thống tích hợp trọn vẹn từ P1–P5 thành một đường ống hợp nhất qua entry point `src/run_pipeline.py` (hoặc `.\run.ps1`):

1. **Source & Ingest/Verify (`ingest_trips.py`, `preflight`/`ingest_verify`):** Đọc `JC-202401-citibike-tripdata.csv.zip` (`1,883,296 bytes`, `50,661` dòng, SHA-256 `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15`), đối chiếu `manifest.json` và `zipfile.testzip()` trước khi xử lý.
2. **Process & Store Staging (`storage_pipeline.py` qua `run_pipeline.py`):** Tách Silver Parquet (`citibike_trips`: `49,838` dòng, 2 file, `2,890,967 B`) và Quarantine (`citibike_trips_rejected`: `823` dòng kèm `reject_reason`, `35,701 B`), rồi tạo 3 bảng Gold Parquet (`gold_hourly_station_flow`: `32,677` dòng, `gold_daily_station_flow`: `2,636` dòng, `gold_member_usage`: `4` dòng; tổng `244,086 B`) trong thư mục `.staging_<run_id>/`.
3. **Quality Gate & Atomic-Style Publish (`quality_gate_cp5.py`):** Kiểm chứng 8/8 cổng chất lượng ngay trên staging trước khi swap vào `data/silver/` và `data/gold/`. Nếu fail ở bất kỳ bước nào, hủy staging và **bảo toàn nguyên vẹn output hợp lệ trước đó**.
4. **Serving & Monitoring (`serving_query.py`, `run_logging.py`):** Chạy 4 truy vấn Spark SQL nghiệp vụ trên Gold Parquet và xuất log cấu trúc (`.json` + `.log`) đã lọc thông tin nhạy cảm (`[REDACTED]`, `<USER>`).

### Quyết định kiến trúc: Batch (`mode: batch`)
- **Tại sao chọn Batch:** Dữ liệu chuyến đi lịch sử Citi Bike được phát hành theo archive hàng tháng; nghiệp vụ điều phối xe (`net_flow`) và hành vi khách hàng đòi hỏi đối soát 100% không trùng lặp (`49,838 + 823 = 50,661`) và khả năng rerun idempotent hơn là độ trễ dưới giây.
- **SLA mục tiêu:** `< 30 giây` cho toàn bộ pipeline 1 tháng JC (~50k dòng); thực đo E2E đạt **`6.64s–8.67s`**.
- **Chi phí & giới hạn:** Vận hành Spark `local[*]` không tốn chi phí cụm Kafka/ZooKeeper; giới hạn demo gồm: chỉ mới kiểm chứng 1 snapshot tháng `JC-202401`, `net_flow` là proxy lưu lượng chuyến đi (không phải tồn kho vật lý), và `src/ingest_gbfs.py` giữ vai trò chụp snapshot GBFS rời rạc (streaming là phần mở rộng sau môn học).

Xem hợp đồng chi tiết từng mũi tên tại [docs/architecture.md](../docs/architecture.md).

---

## 2. Chạy End-to-End Một Lệnh & Kết Quả Nghiệp Vụ

### Lệnh chạy duy nhất (One-Command Entrypoint)
```powershell
.\.venv\Scripts\python.exe src/run_pipeline.py --serving-output-md reports/serving_output_sample.md --log-dir reports/logs --log-stem e2e_jc202401
# Hoặc wrapper PowerShell:
.\run.ps1 --serving-output-md reports/serving_output_sample.md
```

### Kết quả chạy thực tế trên `JC-202401` (`run_id`: `e2e_20261217T151843_880473Z`)
- **Đối soát tầng dữ liệu:** `Bronze (50,661)` = `Silver Accepted (49,838)` + `Silver Rejected (823)` (`non_positive_duration`: 2, `same_station_under_1min`: 821).
- **Serving (`ride_date = '2024-01-15'`, xem [reports/serving_output_sample.md](serving_output_sample.md)):**
  - **Top thiếu xe (Đội điều phối):** `JC115` Grove St PATH (`dep=67, arr=46, net=-21`), `HB202` 14 St Ferry (`-12`), `JC009` Hamilton Park (`-8`), `HB402` (`-8`), `JC057` (`-6`).
  - **Top dư xe:** `HB102` (`+6`), `JC066` (`+6`), `HB103` (`+6`), `JC110` (`+6`), `HB409` (`+5`).
  - **Hành vi người dùng (toàn tháng):** `member/weekday` `34,136` chuyến (`68.49%`, TB `470.59s`), `member/weekend` `7,878` (`15.81%`, `484.30s`), `casual/weekday` `5,649` (`11.33%`, `766.97s`), `casual/weekend` `2,175` (`4.36%`, `882.33s`).
- **Freshness & Monitoring:** `freshness_min_ride_date = 2024-01-01`, `freshness_max_ride_date = 2024-01-31`, `freshness_max_ended_at = 2024-02-01 12:21:36`, `reject_rate_pct = 1.62%`, `serving_error_rate_pct = 0.0%`, `serving_runtime_sec = 0.5552s`.

---

## 3. Kiểm Thử 3 Cấp & Bộ Test Bắt Buộc T01–T06

### 3.1. Bộ test bắt buộc T01–T06 (`src/verify_cp6.py` -> [reports/test-results.csv](test-results.csv))

| ID | Kịch bản kiểm tra | Kết quả thực đo (Actual) | Status | Bằng chứng (Evidence) |
| :--- | :--- | :--- | :---: | :--- |
| **T01** | Happy path (6 trips chuẩn) | `exit=0`; Silver=6, Rej=0; Gold daily dep=6, arr=6, net=0; Serving deficit=`ST1(-3)`, surplus=`ST2(+3)` | **PASS** | `reports/logs/t01_happy_path.log` |
| **T02** | Quality (null, trùng, sai kiểu, quy tắc) | `exit=0`; 9 raw → 4 accepted + 5 rejected (`null_ride_id=1`, `duplicate_ride_id=1`, `invalid_timestamp=1`, `non_positive_duration=1`, `same_station_under_1min=1`) | **PASS** | `reports/logs/t02_quality.log` |
| **T03** | Reconciliation (`JC-202401` thật) | `50,661 = 49,838 + 823`; `Member=49,838`; `Dep=49,837` (1 null start); `Arr=49,671` (167 null end); `Net=-166`; grain unique 100% | **PASS** | `reports/logs/t03_reconciliation_jc202401.log` |
| **T04** | Rerun idempotency (Run 1 vs Run 2) | `exit=0`; SHA-256 logic 5 bảng + Serving khớp 100%; Bronze SHA-256 bất biến | **PASS** | `reports/logs/t04_rerun_idempotency.log` |
| **T05** | Fault sandbox (thiếu input / bad config) | `exit=1` (`ingest_verify` & `preflight`); log `status=FAILED` rõ; Silver/Gold sạch trước đó giữ nguyên 100% | **PASS** | `reports/logs/t05_fault_missing_input.log`, `t05_fault_bad_config.log` |
| **T06** | Recovery sau lỗi & đối chiếu T01 | Khôi phục input/config → `exit=0`, `status=SUCCESS`, digest Silver/Gold khớp T01 100% | **PASS** | `reports/logs/t06_recovery.log` |

### 3.2. Kiểm thử tự động Pytest (`.\.venv\Scripts\python.exe -m pytest tests -v`)
- **Tổng kết:** **33/33 tests PASSED** (bao gồm 27 test nền CP2–CP5 + 6 test mới 3 cấp độ Unit/Data, Integration, End-to-End CLI trong `tests/test_cp6_e2e_and_fault_recovery.py`).

---

## 4. Benchmark Cuối Kỳ & Giám Sát ([reports/benchmark_cp6.csv](benchmark_cp6.csv))

Thực hiện bằng `src/benchmark_cp6.py --runs 3` trên cùng snapshot `JC-202401` (1 warm-up loại trừ + 3 lượt đo luân phiên, xác minh 100% SHA-256 logic giống nhau giữa Baseline và Optimized):

| Cấu hình | 3 lần chạy đo (s) | Median (s) | Mean ± Stdev (s) | CV (%) | Speedup | Silver / Gold Bytes | Correctness | Quyết định |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **B0_baseline_e2e** (`partitions=200`, no broadcast, no cache) | `[7.6542, 7.141, 7.1404]` | **7.1410** | `7.3119 ± 0.2965` | 4.06% | 1.00x | `2,892,270` / `244,086` | PASS | BASELINE |
| **B1_optimized_e2e** (`partitions=4`, broadcast, Silver cache) | `[6.6426, 7.1394, 6.1405]` | **6.6426** | `6.6408 ± 0.4995` | 7.52% | **1.08x** (-6.98%) | `2,890,967` / `244,086` | PASS | **KEEP** |

**Phân tích trung thực & kế thừa CP4–CP5:**
- Trên **benchmark E2E warm-JVM CP6**, `B1_optimized_e2e` nhanh hơn `6.98%` (**`6.6426s` vs `7.1410s`**, `1.08x`). Mức cải thiện vừa phải hơn CP4 (`28.68s -> 20.04s`, **`1.43x` / -30.1%** ở `reports/benchmark.csv`) vì pipeline CP6 bật sẵn **Spark AQE (`spark.sql.adaptive.enabled=true`)** tự động gộp shuffle partitions nhỏ ở runtime và tập `JC-202401` (~1.88 MB ZIP) nằm gọn trong OS page cache.
- Kết hợp cùng benchmark lưu trữ CP5 (`reports/benchmark_cp5.csv`): Parquet Snappy giảm **73.90% dung lượng** so với CSV (`2.89 MB` vs `11.08 MB`) và hỗ trợ `ReadSchema` + `PushedFilters`. Do đó giữ cấu hình `B1_optimized_e2e` (`KEEP`).

---

## 5. Kết Luận Nghiệm Thu & Chuẩn Bị Buổi 15

- **Trạng thái nghiệm thu:** **`READY`** — Đầy đủ E2E 1 lệnh, T01–T06 PASS 6/6, Pytest 33/33 PASS, benchmark có số từng lần đo & kiểm tra đúng đắn, log sanitized không lộ secrets, `README.md` đầy đủ cho nhóm khác chạy lại, `reports/issue-log.md` có 0 P0/P1 mở và 4 P2 có người phụ trách rõ ràng.
- **Trả lời nhanh Exit Ticket (Buổi 14):**
  1. **Một điều hệ thống đã chứng minh được + evidence:** Chạy trọn vẹn từ Bronze ZIP đến Spark SQL Serving chỉ với 1 lệnh (`src/run_pipeline.py`), vượt qua T01–T06 và 33/33 pytest, bảo toàn output sạch khi gặp fault (`reports/test-results.csv`, `reports/logs/t05_fault_*.log`).
  2. **Rủi ro/giới hạn quan trọng nhất còn lại:** Swap thư mục trên local filesystem chỉ đảm bảo an toàn đơn tiến trình (chưa có giao dịch ACID đa writer như Delta Lake) và phạm vi dữ liệu mới giới hạn ở 1 tháng `JC-202401` kèm một số trạm ngoài vùng NJ (`ISS-CP6-04`, `ISS-CP6-05`).
  3. **Hành động trước Buổi 15:** Đinh Thiện Bản & Hà Thị Ngọc rà soát `ISS-CP6-04`/`05` trước Buổi 15 (T-2 ngày); Lê Văn Sĩ & Phan Phước Doanh chốt commit & chạy diễn tập kịch bản demo live 5 phút + phương án dự phòng log/slide trước bảo vệ, xác nhận lại bằng `.\.venv\Scripts\python.exe src/verify_cp6.py` và `pytest tests -v`.
