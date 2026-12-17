# ISSUE LOG & KẾ HOẠCH KHẮC PHỤC (CHECKPOINT 6 — NHÓM 11)

- **Dự án:** CitiBike-StationPulse
- **Repository:** https://github.com/Cayder123/CitiBike-StationPulse
- **Cập nhật lần cuối:** 2026-12-17
- **Trạng thái blocker hiện tại:** **0 P0 mở** | **0 P1 mở** | **4 P2 mở (không chặn demo, có kế hoạch xử lý trước Buổi 15)**
- **Phân mức nghiêm trọng:**
  - `P0 – Blocker`: Không chạy được, sai kết quả trọng yếu, lộ dữ liệu/secrets.
  - `P1 – Major`: Không tái lập được, lỗi phục hồi khi sự cố, thiếu serving chính.
  - `P2 – Minor`: Giới hạn quy mô/phạm vi đã biết, cải tiến vận hành hoặc hiển thị.

---

## 1. Danh Sách Issue Đã Xử Lý Trong Checkpoint 6 (Đã Retest PASS)

| ID | Mức | Mô tả vấn đề | Cách khắc phục đã triển khai | Người phụ trách | Trạng thái | Bằng chứng kiểm chứng (Retest) |
| :--- | :---: | :--- | :--- | :--- | :---: | :--- |
| **ISS-CP6-01** | `P0` | Chưa có entry point chạy end-to-end 1 lệnh duy nhất; người dùng phải chạy rời rạc 4–5 script (`storage_pipeline`, `quality_gate_cp5`, `serving_query`) và dễ truyền sai đường dẫn. | Xây dựng `src/run_pipeline.py` và wrapper `.\run.ps1`, đọc cấu hình tập trung từ `config/project.example.yaml` (`PipelineConfig`), trả exit code `0`/`1` rõ ràng. | Lê Văn Sĩ | **FIXED** | `T01`, `T03` trong `reports/test-results.csv` (`exit=0`, 8/8 checks PASS) & `pytest` (`33 passed`). |
| **ISS-CP6-02** | `P0` | `storage_pipeline.py` ghi trực tiếp `overwrite` lên `data/silver/` và `data/gold/` trước khi chạy Quality Gate — nếu gặp input lỗi hoặc gate fail giữa chừng có nguy cơ làm hỏng dữ liệu sạch trước đó. | Trong `src/run_pipeline.py`, toàn bộ Silver/Gold được ghi và kiểm tra 8 cổng chất lượng trong `.staging_<run_id>/`; chỉ swap sang đích (`_promote_directory`) sau khi PASS 100%. | Đinh Thiện Bản | **FIXED** | `T05` (`reports/logs/t05_fault_missing_input.log`, `t05_fault_bad_config.log`), `T06` (`t06_recovery.log`), & `test_corrupted_zip_fails_safely_and_preserves_prior_output` PASS. |
| **ISS-CP6-03** | `P1` | Thiếu log cấu trúc thống nhất theo lần chạy (Run ID, git commit, thời gian từng stage, freshness) và thiếu kiểm thử tự động T01–T06 + che tên người dùng/secret trong log nộp. | Tạo `src/common/run_logging.py` (`RunLogger`, `sanitize_value`) xuất cặp `.json`/`.log` đã che secret & `<USER>`; bổ sung `src/verify_cp6.py` + `tests/test_cp6_e2e_and_fault_recovery.py`. | Hồ Thị Quỳnh Uyên | **FIXED** | `reports/logs/t03_reconciliation_jc202401.json`, `reports/test-results.csv` (6/6 PASS), `test_run_logger_sanitizes_secrets_and_user_paths` PASS. |

---

## 2. Danh Sách Issue / Rủi Ro Còn Mở Trước Bảo Vệ Cuối Kỳ (Buổi 15)

| ID | Mức | Mô tả vấn đề / Giới hạn | Người phụ trách | Hạn hoàn thành | Kế hoạch xử lý / Giảm thiểu | Cách kiểm chứng sau sửa |
| :--- | :---: | :--- | :--- | :---: | :--- | :--- |
| **ISS-CP6-04** | `P2` | Một số chuyến trong `JC-202401` bắt đầu hoặc kết thúc ở trạm bên ngoài Jersey City/Hoboken không nằm trong `data/dim_stations/station_dimension.csv` (127 trạm), dẫn đến `station_name = NULL` sau left join ở Gold (không làm mất hay nhân đôi chuyến). | Hà Thị Ngọc | Trước Buổi 15 (T-3 ngày) | Mở rộng `station_dimension.csv` từ snapshot mới hơn hoặc bổ sung cột `is_outside_jc_zone` / fallback `station_name` từ dữ liệu raw nếu cần hiển thị báo cáo. | `T03` + kiểm tra query `SELECT COUNT(*) FROM gold_daily_station_flow WHERE station_name IS NULL` giảm về `0` hoặc phân loại rõ ngoài vùng JC. |
| **ISS-CP6-05** | `P2` | Cơ chế `_promote_directory` trên local filesystem giảm rủi ro ghi nửa chừng bằng staging-swap đơn tiến trình, nhưng không cung cấp giao dịch ACID đa tiến trình phân tán như Delta Lake / Apache Iceberg. | Đinh Thiện Bản | Trước Buổi 15 (T-2 ngày) | Ghi rõ giới hạn single-writer trong tài liệu vận hành; thiết kế hướng nâng cấp Delta Lake/Iceberg hoặc PostgreSQL/ClickHouse serving khi scale 100x (~5M dòng). | Chạy rerun `T04` và kiểm tra tài liệu `docs/architecture.md` & `README.md` mục Limitations. |
| **ISS-CP6-06** | `P2` | Script `src/ingest_gbfs.py` chỉ chụp snapshot rời rạc theo yêu cầu, chưa tích hợp thành luồng Kafka + Spark Structured Streaming (được định vị là Batch cho CP6 theo Slide 7). | Phan Phước Doanh | Tùy chọn sau Buổi 15 | Giữ quyết định kiến trúc Batch cho bảo vệ Buổi 15 (có SLA & trade-off rõ ràng); chuẩn bị demo phụ snapshot `ingest_gbfs.py --dry-run` giải thích cầu nối streaming. | `.\.venv\Scripts\python.exe src/ingest_gbfs.py --dry-run` exit `0` + `test_spark_verify_gbfs_json` PASS. |
| **ISS-CP6-07** | `P2` | Trên máy local SSD với Spark AQE bật, tập `JC-202401` (49,838 dòng) chạy ~6.64s vs 7.14s (`1.08x`, CV 7.52%) — độ chênh tuyệt đối nhỏ (~0.5s) do dữ liệu nằm gọn trong OS page cache, khác với mức giảm `30.1%` (`28.68s -> 20.04s`) ở benchmark tiến trình tách biệt CP4. | Lê Văn Sĩ & Phan Phước Doanh | Trước Buổi 15 (T-2 ngày) | Trình bày trung thực cả 2 góc nhìn benchmark (`benchmark.csv` CP4, `benchmark_cp5.csv` -73.90% bytes, `benchmark_cp6.csv` E2E warm-JVM) kèm phân tích AQE & kế hoạch test tập `NYC` (~350MB) nếu cần minh họa thêm quy mô lớn. | `.\.venv\Scripts\python.exe src/benchmark_cp6.py --runs 3` tạo `reports/benchmark_cp6.csv` có `correctness_verified=PASS`. |
