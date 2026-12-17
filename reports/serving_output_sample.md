# KẾT QUẢ SERVING LAYER (SPARK SQL TRÊN GOLD PARQUET)

- **Snapshot:** `JC-202401`
- **Filter áp dụng:** `ride_date = '2024-01-15'`
- **Thời điểm chạy (Timestamp):** `2026-12-17 15:18:52 UTC`
- **Engine:** Apache Spark SQL (`local[*]`) đọc trực tiếp từ `data/gold/*.parquet`

## Query 1A: Top 5 Trạm Thiếu Xe Nhiều Nhất (Net-Flow Âm Sâu Nhất)
- **Người dùng nghiệp vụ:** Đội điều phối xe (Citi Bike Rebalancing Operations)
- **Bảng nguồn & Grain:** `gold_daily_station_flow (grain: station_id x ride_date)`
- **Đơn vị đo:** departures (chuyến), arrivals (chuyến), net_flow (chuyến = arrivals - departures)

| station_id | station_name | departures | arrivals | net_flow |
| --- | --- | --- | --- | --- |
| JC115 | Grove St PATH | 67 | 46 | -21 |
| HB202 | 14 St Ferry - 14 St & Shipyard Ln | 22 | 10 | -12 |
| JC009 | Hamilton Park | 34 | 26 | -8 |
| HB402 | Madison St & 1 St | 26 | 18 | -8 |
| JC057 | Riverview Park | 11 | 5 | -6 |

## Query 1B: Top 5 Trạm Dư Xe Nhiều Nhất (Net-Flow Dương Cao Nhất)
- **Người dùng nghiệp vụ:** Đội điều phối xe (Citi Bike Rebalancing Operations)
- **Bảng nguồn & Grain:** `gold_daily_station_flow (grain: station_id x ride_date)`
- **Đơn vị đo:** departures (chuyến), arrivals (chuyến), net_flow (chuyến = arrivals - departures)

| station_id | station_name | departures | arrivals | net_flow |
| --- | --- | --- | --- | --- |
| HB102 | Hoboken Terminal - River St & Hudson Pl | 66 | 72 | 6 |
| JC066 | Newport PATH | 32 | 38 | 6 |
| HB103 | South Waterfront Walkway - Sinatra Dr & 1 St | 9 | 15 | 6 |
| JC110 | JC Medical Center | 9 | 15 | 6 |
| HB409 | Clinton St & Newark St | 14 | 19 | 5 |

## Query 2: Hành Vi & Tỷ Trọng Người Dùng (Member vs Casual x Weekday vs Weekend)
- **Người dùng nghiệp vụ:** Nhóm Product & Capacity Planning
- **Bảng nguồn & Grain:** `gold_member_usage (grain: member_casual x day_type)`
- **Đơn vị đo:** total_trips (chuyến), pct_of_total_trips (%), avg_duration_sec (giây), avg_duration_min (phút)

| member_casual | day_type | total_trips | pct_of_total_trips | avg_duration_sec | avg_duration_min |
| --- | --- | --- | --- | --- | --- |
| casual | weekday | 5649 | 11.33 | 766.97 | 12.78 |
| casual | weekend | 2175 | 4.36 | 882.33 | 14.71 |
| member | weekday | 34136 | 68.49 | 470.59 | 7.84 |
| member | weekend | 7878 | 15.81 | 484.3 | 8.07 |

## Query 3: Top 5 Khung Giờ Hoạt Động Cao Điểm Theo Trạm
- **Người dùng nghiệp vụ:** Đội vận hành trạm theo khung giờ
- **Bảng nguồn & Grain:** `gold_hourly_station_flow (grain: station_id x ride_date x ride_hour)`
- **Đơn vị đo:** departures, arrivals, total_activity, net_flow (chuyến), ride_hour (0-23 giờ địa phương)

| station_id | station_name | ride_date | ride_hour | day_type | departures | arrivals | total_activity | net_flow |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| JC115 | Grove St PATH | 2024-01-15 | 18 | weekday | 9 | 6 | 15 | -3 |
| HB102 | Hoboken Terminal - River St & Hudson Pl | 2024-01-15 | 15 | weekday | 8 | 7 | 15 | -1 |
| HB503 | Madison St & 10 St | 2024-01-15 | 14 | weekday | 8 | 7 | 15 | -1 |
| JC115 | Grove St PATH | 2024-01-15 | 17 | weekday | 7 | 8 | 15 | 1 |
| HB102 | Hoboken Terminal - River St & Hudson Pl | 2024-01-15 | 11 | weekday | 5 | 9 | 14 | 4 |
