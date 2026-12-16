# BÁO CÁO QUALITY GATE & RERUN IDEMPOTENCY (CHECKPOINT 5)

- **Thời điểm kiểm tra:** `2026-12-16 01:35:29 UTC`
- **Bronze Snapshot:** `D:\CitiBike-StationPulse\data\raw\citibike_trips\ingest_date=2026-10-23\run_20261023T151905_908843Z\JC-202401-citibike-tripdata.csv.zip`
- **Bronze SHA-256:** `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15`
- **Trạng thái tổng thể:** **PASS**

## 1. Kết Quả Kiểm Tra 5 Cổng Chất Lượng

| Gate | Tiêu chí kiểm tra | Trạng thái | Chi tiết đối soát |
| :--- | :--- | :---: | :--- |
| 1. Bronze -> Silver | Input = Accepted + Rejected | **PASS** | Bronze=50,661, Accepted=49,838, Rejected=823 ([('non_positive_duration', 2), ('same_station_under_1min', 821)]) |
| 2. Silver Gate | Parquet schema matches contract | **PASS** | Columns=18 |
| 2. Silver Gate | ride_id unique & non-null | **PASS** | null=0, distinct=49,838 vs total=49,838 |
| 2. Silver Gate | Valid timestamps & cleaning rules | **PASS** | invalid_ts=0, same_station_<60s=0 |
| 3. Silver -> Gold | All 3 Gold schemas match contract | **PASS** | Hourly, Daily, Member schemas |
| 3. Silver -> Gold | Grain uniqueness on all 3 Gold tables | **PASS** | Hourly=32677/32677, Daily=2636/2636, Member=4/4 |
| 3. Silver -> Gold | Anti-double-count KPI reconciliation | **PASS** | Member sum=49,838 vs Silver=49,838; Departures=49,837 (expected 49,837, null_start=1); Arrivals=49,671 (expected 49,671, null_end=167); NetFlow=-166 |
| 4. Serving Gate | Serving SQL matches Gold for 2024-01-15 | **PASS** | Verified 5 deficit, 5 surplus, 4 member rows by key |
| 5. Rerun Gate | Chạy lại 2 lần cùng snapshot (idempotency) | **PASS** | Run 1 == Run 2 trên cả 5 bảng Silver/Gold (0 nhân đôi dòng, SHA-256 logic & Bronze bất biến) |

## 2. Thống Kê Kích Thước & Số File Thực Tế (Storage Layout)

| Tầng / Bảng | Số file dữ liệu | Tổng dung lượng (bytes) | Trung bình bytes/file |
| :--- | :---: | :---: | :---: |
| Bronze (`JC-202401` ZIP) | 1 | 1,883,296 | 1,883,296 |
| Silver: `citibike_trips` (Parquet) | 2 | 2,890,967 | 1,445,483.5 |
| Silver: `citibike_trips_rejected` (Parquet) | 1 | 35,701 | 35,701.0 |
| Gold: `gold_hourly_station_flow` (Parquet) | 1 | 222,537 | 222,537.0 |
| Gold: `gold_daily_station_flow` (Parquet) | 1 | 19,493 | 19,493.0 |
| Gold: `gold_member_usage` (Parquet) | 1 | 2,056 | 2,056.0 |

## 3. Bằng Chứng Kiểm Chứng Rerun Idempotency (Run 1 vs Run 2)

- **Bronze SHA-256 trước Run 2:** `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15`
- **Bronze SHA-256 sau Run 2:** `d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15` (Bất biến: `True`)

| Bảng | Run 1 Rows | Run 2 Rows | Run 1 SHA-256 Logic | Run 2 SHA-256 Logic | Khớp 100% |
| :--- | :---: | :---: | :--- | :--- | :---: |
| `silver_trips` | 49,838 | 49,838 | `3171c4c5217345c9...` | `3171c4c5217345c9...` | **PASS** |
| `silver_rejected` | 823 | 823 | `08d3cd28c4b4ee80...` | `08d3cd28c4b4ee80...` | **PASS** |
| `gold_hourly_station_flow` | 32,677 | 32,677 | `23f422d5e592e9af...` | `23f422d5e592e9af...` | **PASS** |
| `gold_daily_station_flow` | 2,636 | 2,636 | `b9fcd76345a82ed0...` | `b9fcd76345a82ed0...` | **PASS** |
| `gold_member_usage` | 4 | 4 | `6d6c62d3b4c9b667...` | `6d6c62d3b4c9b667...` | **PASS** |
