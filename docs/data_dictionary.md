# CitiBike-StationPulse Data Dictionary & Schema Reference

This document outlines the data schemas for both historical monthly trip records and live General Bikeshare Feed Specification (GBFS) snapshot feeds.

---

## 1. Historical Trip Data (CSV Schema)

Citi Bike publishes trip data in standardized CSV formats. Starting from February 2021, records conform to the following schema:

| Column Name | Data Type | Nullable | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `ride_id` | String | No | Unique 16-character identifier for each trip | `655CCEB034843684` |
| `rideable_type` | String | No | Type of bicycle used (`classic_bike`, `electric_bike`) | `classic_bike` |
| `started_at` | Timestamp | No | Trip departure timestamp (UTC/Local) `YYYY-MM-DD HH:MM:SS` | `2024-01-01 00:02:15` |
| `ended_at` | Timestamp | No | Trip completion timestamp `YYYY-MM-DD HH:MM:SS` | `2024-01-01 00:15:30` |
| `start_station_name` | String | Yes | Name of origin Citi Bike station | `Hoboken Terminal - River St & Hudson Pl` |
| `start_station_id` | String | Yes | System station identifier for origin | `HB102` |
| `end_station_name` | String | Yes | Name of destination Citi Bike station | `South Waterfront Walkway - Sinatra Dr & 1 St` |
| `end_station_id` | String | Yes | System station identifier for destination | `HB103` |
| `start_lat` | Double | Yes | Origin station latitude in decimal degrees | `40.736004` |
| `start_lng` | Double | Yes | Origin station longitude in decimal degrees | `-74.030865` |
| `end_lat` | Double | Yes | Destination station latitude in decimal degrees | `40.736982` |
| `end_lng` | Double | Yes | Destination station longitude in decimal degrees | `-74.027781` |
| `member_casual` | String | No | Rider subscription classification (`member` vs `casual`) | `member` |

> [!NOTE]
> For rides where users dock bikes outside geofenced stations or e-bike dropoffs, `start_station_name` / `end_station_name` may be null while coordinates remain populated.

---

## 2. GBFS Realtime Feeds (JSON Schema)

GBFS (General Bikeshare Feed Specification) feeds represent point-in-time snapshots of station locations and instantaneous dock availability.

### 2.1 `station_information.json`
Static metadata describing all active docking stations in the fleet.

```json
{
  "station_id": "HB102",
  "name": "Hoboken Terminal - River St & Hudson Pl",
  "short_name": "HB102",
  "lat": 40.736004,
  "lon": -74.030865,
  "region_id": "71",
  "capacity": 30,
  "rental_methods": ["KEY", "CREDITCARD"]
}
```

### 2.2 `station_status.json`
Dynamic snapshot representing current availability.

```json
{
  "station_id": "HB102",
  "num_bikes_available": 12,
  "num_ebikes_available": 4,
  "num_bikes_disabled": 0,
  "num_docks_available": 18,
  "num_docks_disabled": 0,
  "is_installed": 1,
  "is_renting": 1,
  "is_returning": 1,
  "last_reported": 1704067200
}
```

> [!IMPORTANT]
> **Station Availability Caveat**:
> GBFS captures current real-time status. A single GBFS snapshot CANNOT reconstruct historical bike shortages. To analyze historical imbalance, StationPulse computes station pick-up and drop-off net-flows from historical trip records as an analytical proxy.

---

## 3. Pipeline Ingestion Manifest Schema (`manifest.json`)

Stored alongside every raw partition for provenance tracking.

| Key | Type | Description |
| :--- | :--- | :--- |
| `schema_version` | String | Manifest schema version (`1.0.0`) |
| `dataset` | String | Dataset identifier (`citibike_trips`, `gbfs_station_information`) |
| `source_url` | String | Exact remote download endpoint |
| `source_snapshot` | String | Period tag (`2024-01`, `realtime_snapshot`) |
| `ingested_at_utc` | String | UTC ISO-8601 execution timestamp |
| `run_id` | String | Execution run identifier (`run_YYYYMMDDTHHMMSS_ffffffZ`; collision suffix may be added) |
| `filename` | String | Downloaded artifact basename |
| `bytes` | Integer | Exact byte count on disk |
| `record_count` | Integer \| null | Verified rows (CSV rows or station count) |
| `sha256` | String | Cryptographic 64-character SHA-256 hash |
| `destination` | String | Relative destination path |
| `status` | String | Outcome state: `success`, `skipped`, or `failed` |
| `pipeline_version` | String | Semantic version of the code (`0.1.0`) |
| `git_commit` | String \| null | Current git commit hash when ingested |
| `notes` | String \| null | Supplemental diagnostic context |

---

## 4. Silver Layer Schemas & Quality Policy (Checkpoint 5)

Tầng Silver được sinh bởi `src/storage_pipeline.py` tại `data/silver/` dưới định dạng Parquet (`snappy`).

### 4.1. `data/silver/citibike_trips/` (49,838 rows — Clean)

| Column Name | Parquet Type | Nullable | Derivation / Policy |
| :--- | :--- | :--- | :--- |
| `ride_id` | `string` | No | Khóa duy nhất cấp chuyến đi (`count == countDistinct == 49,838`) |
| `rideable_type` | `string` | Yes | `classic_bike` hoặc `electric_bike` |
| `started_at` | `timestamp` | No | Cast từ chuỗi `yyyy-MM-dd HH:mm:ss` |
| `ended_at` | `timestamp` | No | Bắt buộc `ended_at > started_at` |
| `ride_date` | `date` | No | `to_date(started_at)` |
| `ride_hour` | `int` | No | `hour(started_at)` (`0..23`) |
| `day_type` | `string` | No | `weekend` (Thứ 7, Chủ Nhật) hoặc `weekday` (Thứ 2–Thứ 6) |
| `duration_sec` | `bigint` | No | `unix_timestamp(ended_at) - unix_timestamp(started_at)` (`> 0`) |
| `duration_min` | `double` | No | `round(duration_sec / 60.0, 4)` |
| `start_station_id` | `string` | Yes | Null ở 1 chuyến hợp lệ (dockless/e-bike start); không dùng cho `departures` |
| `start_station_name` | `string` | Yes | Tên trạm xuất phát gốc |
| `end_station_id` | `string` | Yes | Null ở 167 chuyến hợp lệ (trả xe ngoài trạm); không dùng cho `arrivals` |
| `end_station_name` | `string` | Yes | Tên trạm đích gốc |
| `start_lat`, `start_lng`, `end_lat`, `end_lng` | `double` | Yes | Tọa độ GPS |
| `member_casual` | `string` | Yes | `member` hoặc `casual` |

### 4.2. `data/silver/citibike_trips_rejected/` (823 rows — Quarantined)

Mọi bản ghi không đạt quy tắc làm sạch đều được giữ lại cùng cột `reject_reason` để đảm bảo đối soát `Bronze (50,661) == Accepted (49,838) + Rejected (823)`:

| `reject_reason` | Điều kiện loại | Số dòng (`JC-202401`) |
| :--- | :--- | :---: |
| `null_ride_id` | `ride_id IS NULL` | 0 |
| `duplicate_ride_id` | Trùng `ride_id` (giữ bản ghi đầu tiên theo thứ tự xác định) | 0 |
| `invalid_timestamp` | `started_at IS NULL` hoặc `ended_at IS NULL` | 0 |
| `non_positive_duration` | `ended_at <= started_at` | 2 |
| `same_station_under_1min` | `start_station_id == end_station_id` và `duration_sec < 60` | 821 |

---

## 5. Gold Layer Business Contracts (Checkpoint 5)

Tầng Gold lưu tại `data/gold/` dưới định dạng Parquet (`snappy`), được làm giàu thông tin trạm từ `data/dim_stations/station_dimension.csv` (127 trạm duy nhất, broadcast join không làm nổ dòng).

### 5.1. `gold_hourly_station_flow` (32,677 rows)
- **Grain:** `(station_id, ride_date, ride_hour)` — mỗi dòng là 1 trạm trong 1 giờ của 1 ngày.
- **Công thức KPI:**
  - `departures` (`bigint`, unit: trips): số chuyến có `start_station_id = station_id`, `to_date(started_at) = ride_date`, `hour(started_at) = ride_hour`.
  - `arrivals` (`bigint`, unit: trips): số chuyến có `end_station_id = station_id`, `to_date(ended_at) = ride_date`, `hour(ended_at) = ride_hour`.
  - `net_flow` (`bigint`, unit: trips): `arrivals - departures` (dương = trạm nhận thêm xe, âm = trạm xuất nhiều xe hơn nhận).
  - `avg_duration_sec` (`double`, unit: seconds, nullable): trung bình `duration_sec` của các chuyến xuất phát từ `(station_id, ride_date, ride_hour)`; `NULL` nếu `departures == 0`.
- **Freshness / Update Rule:** Batch overwrite theo snapshot `JC-202401` (sẵn sàng mở rộng sang incremental/streaming trong Buổi 13–14 mà giữ nguyên tên cột và grain).

### 5.2. `gold_daily_station_flow` (2,636 rows)
- **Grain:** `(station_id, ride_date)` — mỗi dòng là 1 trạm trong 1 ngày (bao gồm `2024-02-01` cho 1 chuyến khởi hành `2024-01-31` kết thúc rạng sáng `2024-02-01`).
- **Công thức KPI:** `departures`, `arrivals`, `net_flow = arrivals - departures`.
- **Đối soát chống double-count:** `SUM(departures) = 49,837` (khớp `49,838 - 1` chuyến null `start_station_id`), `SUM(arrivals) = 49,671` (khớp `49,838 - 167` chuyến null `end_station_id`), `SUM(net_flow) = -166`.

### 5.3. `gold_member_usage` (4 rows)
- **Grain:** `(member_casual, day_type)` (`member`/`casual` × `weekday`/`weekend`).
- **Công thức KPI:**
  - `total_trips` (`bigint`, unit: trips): tổng số chuyến đi (`SUM(total_trips) = 49,838 == count(Silver)`).
  - `pct_of_total_trips` (`double`, unit: `%`): `round(total_trips * 100.0 / SUM(total_trips), 2)`.
  - `avg_duration_sec` (`double`, unit: seconds): trung bình thời lượng chuyến (`round(avg(duration_sec), 2)`).
  - `total_duration_sec` (`bigint`, unit: seconds): tổng thời lượng chuyến.
