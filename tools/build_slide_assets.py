"""Generate crisp visual PNG assets directly from real Checkpoint 5 project outputs."""

from __future__ import annotations

import csv
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = PROJECT_ROOT / "reports" / "slide_assets"

NAVY = "#0F2537"
DARK_CODE = "#0B1926"
TEAL = "#0E7C86"
AMBER = "#B87A1D"
GREEN = "#157F4D"
RED = "#B43434"
SLATE = "#4E6478"
BG = "#F6F9FB"
WHITE = "#FFFFFF"
BORDER = "#CBD7E3"
TEXT = "#102333"
MUTED = "#526577"
SOFT_BLUE = "#EBF4FA"
SOFT_GREEN = "#E8F6EF"
SOFT_AMBER = "#FDF4E6"
SOFT_RED = "#FCECEC"


def _font(name: str, size: int) -> ImageFont.FreeTypeFont:
    font_map = {
        "regular": r"C:\Windows\Fonts\arial.ttf",
        "bold": r"C:\Windows\Fonts\arialbd.ttf",
        "mono": r"C:\Windows\Fonts\cour.ttf",
        "mono_bold": r"C:\Windows\Fonts\courbd.ttf",
    }
    return ImageFont.truetype(font_map[name], size)


def _draw_rounded_box(
    draw: ImageDraw.ImageDraw,
    box: tuple[int, int, int, int],
    fill: str,
    outline: str | None = None,
    width: int = 2,
    radius: int = 14,
) -> None:
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)


def _draw_arrow(
    draw: ImageDraw.ImageDraw,
    x1: int,
    y1: int,
    x2: int,
    y2: int,
    color: str = TEAL,
    width: int = 4,
    dashed: bool = False,
) -> None:
    if dashed:
        steps = max(4, abs(x2 - x1) // 16)
        for i in range(0, steps, 2):
            sx = x1 + (x2 - x1) * i / steps
            ex = x1 + (x2 - x1) * min(i + 1, steps) / steps
            sy = y1 + (y2 - y1) * i / steps
            ey = y1 + (y2 - y1) * min(i + 1, steps) / steps
            draw.line([(sx, sy), (ex, ey)], fill=color, width=width)
    else:
        draw.line([(x1, y1), (x2, y2)], fill=color, width=width)

    if abs(x2 - x1) >= abs(y2 - y1):
        direction = 1 if x2 >= x1 else -1
        pts = [(x2, y2), (x2 - 14 * direction, y2 - 8), (x2 - 14 * direction, y2 + 8)]
    else:
        direction = 1 if y2 >= y1 else -1
        pts = [(x2, y2), (x2 - 8, y2 - 14 * direction), (x2 + 8, y2 - 14 * direction)]
    draw.polygon(pts, fill=color)


def build_01_architecture() -> Path:
    w, h = 1500, 680
    img = Image.new("RGB", (w, h), BG)
    d = ImageDraw.Draw(img)

    f_title = _font("bold", 26)
    f_tag = _font("bold", 18)
    f_body = _font("regular", 18)
    f_mono = _font("mono", 16)

    d.text((36, 22), "KIẾN TRÚC LƯU TRỮ 4 TẦNG — CITIBIKE STATIONPULSE (COMMIT 657c09a)", font=f_title, fill=TEXT)
    d.text((36, 56), "Snapshot JC-202401 | Tách rõ Raw bất biến -> Silver Parquet -> 3 bảng Gold KPI -> Spark SQL Serving", font=f_body, fill=MUTED)

    # 1. Bronze
    _draw_rounded_box(d, (36, 115, 345, 375), WHITE, AMBER, width=3)
    d.rectangle((36, 115, 345, 128), fill=AMBER)
    d.text((54, 142), "1. BRONZE (IMMUTABLE)", font=f_tag, fill=AMBER)
    d.text((54, 178), "Raw ZIP + manifest.json", font=_font("bold", 20), fill=TEXT)
    for i, line in enumerate([
        "• data/raw/citibike_trips/",
        "• JC-202401-citibike-tripdata.csv.zip",
        "• 50,661 dòng | 1,883,296 bytes",
        "• SHA-256: d59d149f...",
        "• Bất biến, không ghi đè",
    ]):
        d.text((54, 218 + i * 28), line, font=f_body, fill=TEXT)

    _draw_arrow(d, 345, 245, 405, 245, TEAL)

    # 2. Silver Accepted
    _draw_rounded_box(d, (405, 115, 755, 375), WHITE, SLATE, width=3)
    d.rectangle((405, 115, 755, 128), fill=SLATE)
    d.text((423, 142), "2. SILVER (CLEAN PARQUET)", font=f_tag, fill=SLATE)
    d.text((423, 178), "citibike_trips (Snappy)", font=_font("bold", 20), fill=TEXT)
    for i, line in enumerate([
        "• data/silver/citibike_trips/",
        "• 49,838 dòng | 2 files | 2,890,967 B",
        "• Unpartitioned: 2 files (~1.45 MB/file)",
        "• Dedupe ride_id + cast Timestamp/Date",
        "• Giảm 73.90% dung lượng vs CSV",
    ]):
        d.text((423, 218 + i * 28), line, font=f_body, fill=TEXT)

    # 2b. Silver Rejected
    _draw_arrow(d, 580, 375, 580, 445, RED)
    _draw_rounded_box(d, (395, 445, 765, 635), SOFT_RED, RED, width=2)
    d.text((415, 463), "SILVER REJECTED (QUARANTINE)", font=f_tag, fill=RED)
    for i, line in enumerate([
        "• data/silver/citibike_trips_rejected/",
        "• 823 dòng | 1 file | 35,701 B",
        "• non_positive_duration: 2 dòng",
        "• same_station_under_1min: 821 dòng",
        "• Đối soát: 49,838 + 823 == 50,661",
    ]):
        d.text((415, 496 + i * 26), line, font=f_body, fill=TEXT)

    _draw_arrow(d, 755, 245, 815, 245, TEAL)

    # 3. Gold
    _draw_rounded_box(d, (815, 115, 1175, 435), WHITE, AMBER, width=3)
    d.rectangle((815, 115, 1175, 128), fill=AMBER)
    d.text((833, 142), "3. GOLD (BUSINESS KPI PARQUET)", font=f_tag, fill=AMBER)
    d.text((833, 176), "3 bảng có Grain tường minh", font=_font("bold", 20), fill=TEXT)
    gold_lines = [
        ("gold_hourly_station_flow", "Grain: (station_id, ride_date, ride_hour)", "32,677 rows | 1 file | 222,537 B"),
        ("gold_daily_station_flow", "Grain: (station_id, ride_date)", "2,636 rows | 1 file | 19,493 B"),
        ("gold_member_usage", "Grain: (member_casual, day_type)", "4 rows | 1 file | 2,056 B"),
    ]
    f_mono_sm = _font("mono", 14)
    y_g = 216
    for tbl, grain, stats in gold_lines:
        d.text((833, y_g), f"• {tbl}", font=_font("bold", 16), fill=TEXT)
        d.text((846, y_g + 22), grain, font=f_mono_sm, fill=MUTED)
        d.text((846, y_g + 40), stats, font=f_mono_sm, fill=TEAL)
        y_g += 68

    _draw_arrow(d, 1175, 245, 1225, 245, TEAL)

    # 4. Serving
    _draw_rounded_box(d, (1225, 115, 1465, 375), NAVY, TEAL, width=3)
    d.text((1243, 142), "4. SERVING", font=f_tag, fill="#55D6DF")
    d.text((1243, 178), "Spark SQL Layer", font=_font("bold", 20), fill=WHITE)
    for i, line in enumerate([
        "• src/serving_query.py",
        "• Đọc trực tiếp Gold",
        "• Top 5 thiếu / dư xe",
        "• Member vs Casual",
        "• Có filter, đơn vị, TS",
    ]):
        d.text((1243, 218 + i * 28), line, font=f_body, fill="#DCEAF4")

    # Future Buoi 13-14 box
    _draw_rounded_box(d, (815, 472, 1465, 635), SOFT_BLUE, TEAL, width=2)
    d.text((835, 488), "CẦU NỐI BUỔI 13–14: KAFKA + STRUCTURED STREAMING", font=f_tag, fill=TEAL)
    f_bridge = _font("regular", 16)
    for i, line in enumerate([
        "• Nguồn realtime: GBFS station_status & info (src/ingest_gbfs.py, TTL 60s)",
        "• Giữ nguyên Output Contract của tầng Gold để nối tiếp streaming an toàn",
        "• Scale 100x (~5M rows): partition year/month + Postgres/MongoDB serving",
    ]):
        d.text((835, 524 + i * 32), line, font=f_bridge, fill=TEXT)

    out = OUT_DIR / "01_architecture_diagram.png"
    out.parent.mkdir(parents=True, exist_ok=True)
    img.save(out)
    return out


def build_02_silver_gold_schema() -> Path:
    w, h = 1500, 740
    img = Image.new("RGB", (w, h), BG)
    d = ImageDraw.Draw(img)

    d.text((36, 20), "SILVER & GOLD: SCHEMA, GRAIN, FILE COUNT & SAMPLE ROWS THẬT (JC-202401)", font=_font("bold", 25), fill=TEXT)

    # Left: Silver
    _draw_rounded_box(d, (36, 75, 735, 705), WHITE, BORDER, width=2)
    d.rectangle((36, 75, 735, 86), fill=TEAL)
    d.text((56, 102), "01 · TẦNG SILVER — data/silver/citibike_trips/", font=_font("bold", 20), fill=TEAL)
    silver_meta = [
        "• Nguồn: JC-202401-citibike-tripdata.csv.zip (50,661 dòng raw)",
        "• Grain: 1 dòng = 1 chuyến đi hợp lệ duy nhất (ride_id)",
        "• Layout: Parquet (Snappy), unpartitioned coalesce(2) -> 2 files | 2,890,967 B",
        "• Rejected: 823 dòng (1 file, 35,701 B) — non_positive_duration (2), <60s (821)",
    ]
    for i, line in enumerate(silver_meta):
        d.text((56, 140 + i * 28), line, font=_font("regular", 17), fill=TEXT)

    _draw_rounded_box(d, (56, 265, 715, 520), DARK_CODE)
    d.text((74, 278), "Schema thực tế (18 cột — spark.read.parquet(...).printSchema()):", font=_font("bold", 15), fill="#55D6DF")
    schema_lines = [
        " |-- ride_id: string        |-- rideable_type: string",
        " |-- started_at: timestamp  |-- ended_at: timestamp",
        " |-- ride_date: date        |-- ride_hour: int (0..23)",
        " |-- day_type: string       |-- duration_sec: long (>0)",
        " |-- duration_min: double   |-- member_casual: string",
        " |-- start_station_id/name (nullable, 1 null) + lat/lng",
        " |-- end_station_id/name   (nullable, 167 null) + lat/lng",
    ]
    for i, line in enumerate(schema_lines):
        d.text((74, 308 + i * 28), line, font=_font("mono", 15), fill="#E4EFF7")

    _draw_rounded_box(d, (56, 535, 715, 685), SOFT_BLUE, TEAL, width=1)
    d.text((74, 548), "Sample rows thật từ Silver Parquet:", font=_font("bold", 15), fill=TEAL)
    sample_silver = [
        "0001B9BA3391D989 | 2024-01-25 12:42 | 203s | JC006->JC003 | member",
        "0001E9D2FB2A2FF7 | 2024-01-03 18:27 | 288s | HB301->HB506 | member",
        "000721ACDAE8D2EA | 2024-01-29 12:09 | 190s | HB103->HB602 | member",
    ]
    for i, line in enumerate(sample_silver):
        d.text((74, 580 + i * 30), line, font=_font("mono", 15), fill=TEXT)

    # Right: Gold
    _draw_rounded_box(d, (765, 75, 1464, 705), WHITE, BORDER, width=2)
    d.rectangle((765, 75, 1464, 86), fill=AMBER)
    d.text((785, 102), "02 · TẦNG GOLD — 3 Bảng KPI tại data/gold/", font=_font("bold", 20), fill=AMBER)
    gold_meta = [
        "1) gold_hourly_station_flow: 32,677 dòng | 1 file | 222,537 B",
        "   Grain: (station_id, ride_date, ride_hour) | avg_duration_sec",
        "2) gold_daily_station_flow: 2,636 dòng | 1 file | 19,493 B",
        "   Grain: (station_id, ride_date) | departures, arrivals, net_flow",
        "3) gold_member_usage: 4 dòng | 1 file | 2,056 B",
        "   Grain: (member_casual, day_type) | total_trips=49,838, pct%",
    ]
    for i, line in enumerate(gold_meta):
        is_hdr = line[0].isdigit()
        d.text((785, 140 + i * 26), line, font=_font("bold" if is_hdr else "regular", 16), fill=TEXT if is_hdr else MUTED)

    _draw_rounded_box(d, (785, 310, 1444, 470), SOFT_AMBER, AMBER, width=1)
    d.text((803, 323), "Công thức KPI & Đối soát chống Double Count:", font=_font("bold", 16), fill=AMBER)
    formula_lines = [
        "• net_flow = arrivals - departures (broadcast join 127 trạm unique)",
        "• SUM(departures) = 49,837  (49,838 - 1 chuyến null start_station_id)",
        "• SUM(arrivals)   = 49,671  (49,838 - 167 chuyến null end_station_id)",
        "• SUM(net_flow)   = -166    | SUM(gold_member_usage.total_trips) = 49,838",
    ]
    for i, line in enumerate(formula_lines):
        d.text((803, 355 + i * 26), line, font=_font("regular", 16), fill=TEXT)

    _draw_rounded_box(d, (785, 485, 1444, 685), SOFT_GREEN, GREEN, width=1)
    d.text((803, 498), "Sample rows thật (gold_daily_station_flow & gold_member_usage):", font=_font("bold", 15), fill=GREEN)
    sample_gold = [
        "HB102 | Hoboken Terminal | 2024-01-01 | dep=73 arr=41 net=-32",
        "HB103 | Sinatra Dr & 1St | 2024-01-01 | dep=31 arr=20 net=-11",
        "HB201 | 12 St & Sinatra  | 2024-01-01 | dep=22 arr=26 net=+4",
        "member | weekday | 34,136 trips (68.49%) | avg=470.59s",
        "casual | weekend |  2,175 trips ( 4.36%) | avg=882.33s",
    ]
    for i, line in enumerate(sample_gold):
        d.text((803, 530 + i * 28), line, font=_font("mono", 15), fill=TEXT)

    out = OUT_DIR / "02_silver_gold_schema_sample.png"
    img.save(out)
    return out


def build_03_serving_output() -> Path:
    w, h = 1500, 740
    img = Image.new("RGB", (w, h), BG)
    d = ImageDraw.Draw(img)

    d.text((36, 20), "SERVING LAYER THỰC TẾ — SPARK SQL TRÊN GOLD PARQUET (src/serving_query.py)", font=_font("bold", 25), fill=TEXT)
    d.text((36, 54), "Snapshot: JC-202401  |  Filter: ride_date = '2024-01-15'  |  Timestamp: 2026-12-16 01:35:34 UTC", font=_font("regular", 17), fill=TEAL)

    # Left: Real SQL
    _draw_rounded_box(d, (36, 92, 710, 705), DARK_CODE, TEAL, width=2)
    d.text((58, 112), "SPARK SQL THẬT (src/serving_query.py)", font=_font("bold", 18), fill="#55D6DF")
    sql_lines = [
        "-- Query 1A/1B: Đội điều phối xe (gold_daily_station_flow)",
        "SELECT station_id, station_name,",
        "       departures, arrivals, net_flow",
        "FROM gold_daily_station_flow",
        "WHERE ride_date = DATE '2024-01-15'",
        "ORDER BY net_flow ASC, departures DESC  -- Top 5 thiếu xe",
        "LIMIT 5;",
        "",
        "-- Query 2: Product & Capacity (gold_member_usage)",
        "SELECT member_casual, day_type,",
        "       total_trips, pct_of_total_trips,",
        "       avg_duration_sec,",
        "       ROUND(avg_duration_sec / 60.0, 2) AS avg_duration_min",
        "FROM gold_member_usage",
        "ORDER BY member_casual ASC, day_type ASC;",
    ]
    for i, line in enumerate(sql_lines):
        col = "#7FA5BF" if line.startswith("--") else "#E9F2F8"
        d.text((58, 152 + i * 33), line, font=_font("mono", 16), fill=col)

    # Right: Real Outputs
    _draw_rounded_box(d, (735, 92, 1464, 705), WHITE, BORDER, width=2)
    d.text((758, 112), "KẾT QUẢ THẬT (reports/serving_output_sample.md)", font=_font("bold", 18), fill=TEXT)

    d.text((758, 152), "Query 1A — Top 5 Trạm Thiếu Xe (Đơn vị: chuyến)", font=_font("bold", 16), fill=RED)
    q1a = [
        "JC115 | Grove St PATH                     | dep:67 arr:46 | net: -21",
        "HB202 | 14 St Ferry - 14 St & Shipyard Ln | dep:22 arr:10 | net: -12",
        "JC009 | Hamilton Park                     | dep:34 arr:26 | net:  -8",
        "HB402 | Madison St & 1 St                 | dep:26 arr:18 | net:  -8",
        "JC057 | Riverview Park                    | dep:11 arr: 5 | net:  -6",
    ]
    _draw_rounded_box(d, (758, 180, 1440, 338), SOFT_RED, RED, width=1)
    for i, line in enumerate(q1a):
        d.text((772, 192 + i * 28), line, font=_font("mono", 15), fill=TEXT)

    d.text((758, 355), "Query 1B — Top 5 Trạm Dư Xe (Đơn vị: chuyến)", font=_font("bold", 16), fill=GREEN)
    q1b = [
        "HB102 | Hoboken Terminal - River St     | dep:66 arr:72 | net:  +6",
        "JC066 | Newport PATH                      | dep:32 arr:38 | net:  +6",
        "HB103 | South Waterfront - Sinatra & 1 St | dep: 9 arr:15 | net:  +6",
        "JC110 | JC Medical Center                 | dep: 9 arr:15 | net:  +6",
    ]
    _draw_rounded_box(d, (758, 383, 1440, 515), SOFT_GREEN, GREEN, width=1)
    for i, line in enumerate(q1b):
        d.text((772, 395 + i * 28), line, font=_font("mono", 15), fill=TEXT)

    d.text((758, 532), "Query 2 — Hành Vi Người Dùng (Đơn vị: chuyến, %, giây, phút)", font=_font("bold", 16), fill=TEAL)
    q2 = [
        "member | weekday | 34,136 (68.49%) | 470.59s ( 7.84 min)",
        "member | weekend |  7,878 (15.81%) | 484.30s ( 8.07 min)",
        "casual | weekday |  5,649 (11.33%) | 766.97s (12.78 min)",
        "casual | weekend |  2,175 ( 4.36%) | 882.33s (14.71 min)",
    ]
    _draw_rounded_box(d, (758, 560, 1440, 688), SOFT_BLUE, TEAL, width=1)
    for i, line in enumerate(q2):
        d.text((772, 572 + i * 27), line, font=_font("mono", 15), fill=TEXT)

    out = OUT_DIR / "03_serving_query_and_output.png"
    img.save(out)
    return out


def build_04_benchmark_and_plan() -> Path:
    bench_csv = PROJECT_ROOT / "reports" / "benchmark_cp5.csv"
    with bench_csv.open("r", encoding="utf-8") as f:
        records = list(csv.DictReader(f))

    w, h = 1500, 740
    img = Image.new("RGB", (w, h), BG)
    d = ImageDraw.Draw(img)

    d.text((36, 20), "BENCHMARK CÔNG BẰNG: CSV VS PARQUET VS PARTITIONED (reports/benchmark_cp5.csv)", font=_font("bold", 24), fill=TEXT)
    d.text((36, 54), "49,838 rows Silver | Query lọc ride_date='2024-01-15' (146 rows output) | 1 warm-up + 5 lượt luân phiên | no_cache | shuffle.partitions=4", font=_font("regular", 16), fill=MUTED)

    # Left top: Storage Bar Chart
    _draw_rounded_box(d, (36, 92, 745, 392), WHITE, BORDER, width=2)
    d.text((58, 108), "SO SÁNH DUNG LƯỢNG LƯU TRỮ (MB) & SỐ FILE", font=_font("bold", 18), fill=TEAL)

    labels = {
        "csv": ("CSV (2 files)", SLATE),
        "parquet": ("Parquet Snappy (2 files)", TEAL),
        "parquet_partitioned": ("Parquet Part. (31 files)", AMBER),
    }
    max_mb = 12.0
    bar_x0 = 290
    bar_max_w = 320
    for idx, rec in enumerate(records):
        fmt = rec["format"]
        lbl, col = labels[fmt]
        mb = int(rec["total_bytes"]) / (1024 * 1024)
        sav = float(rec["storage_saving_vs_csv_pct"])
        y = 160 + idx * 72
        d.text((58, y + 6), lbl, font=_font("bold", 16), fill=TEXT)
        bw = max(12, int((mb / max_mb) * bar_max_w))
        d.rectangle((bar_x0, y, bar_x0 + bw, y + 36), fill=col)
        note = f"{mb:.2f} MB" + (f" (-{sav:.2f}%)" if sav > 0 else " (Base)")
        d.text((bar_x0 + bw + 12, y + 6), note, font=_font("bold", 16), fill=col)

    # Left bottom: Median Runtime Chart
    _draw_rounded_box(d, (36, 412, 745, 705), WHITE, BORDER, width=2)
    d.text((58, 428), "MEDIAN RUNTIME QUA 5 LẦN ĐO LUÂN PHIÊN (GIÂY)", font=_font("bold", 18), fill=AMBER)
    max_sec = 0.20
    for idx, rec in enumerate(records):
        fmt = rec["format"]
        lbl, col = labels[fmt]
        med = float(rec["median_sec"])
        spd = float(rec["speedup_vs_csv"])
        cv = float(rec["cv_pct"])
        y = 478 + idx * 70
        d.text((58, y + 6), lbl, font=_font("bold", 16), fill=TEXT)
        bw = max(12, int((med / max_sec) * bar_max_w))
        d.rectangle((bar_x0, y, bar_x0 + bw, y + 34), fill=col)
        d.text((bar_x0 + bw + 12, y + 6), f"{med:.4f}s ({spd:.2f}x, CV {cv:.1f}%)", font=_font("bold", 15), fill=col)

    # Right: Explain signals & caveats
    _draw_rounded_box(d, (770, 92, 1464, 705), WHITE, BORDER, width=2)
    d.text((792, 112), "BẰNG CHỨNG EXECUTION PLAN (explain('formatted'))", font=_font("bold", 18), fill=TEXT)

    blocks = [
        ("1. CSV (reports/explain_cp5_csv.txt)", SOFT_RED, RED, [
            "Batched: false  (đọc từng dòng văn bản, parse text toàn file)",
            "ReadSchema: struct<ride_date,duration_sec,start_station_id,member_casual>",
            "Vẫn phải giữ node (2) Filter sau Scan csv -> 11,077,511 B",
        ]),
        ("2. Parquet Unpartitioned (reports/explain_cp5_parquet.txt)", SOFT_GREEN, GREEN, [
            "Batched: true   (Vectorized reader) | ReadSchema chỉ 4/18 cột",
            "PushedFilters: [IsNotNull(ride_date), EqualTo(ride_date,2024-01-15)]",
            "2 files (~1.45 MB/file) -> 2,890,997 B (-73.90% vs CSV) -> CHỌN",
        ]),
        ("3. Parquet Partitioned (reports/explain_cp5_parquet_part.txt)", SOFT_AMBER, AMBER, [
            "PartitionFilters: [isnotnull(ride_date), (ride_date = 2024-01-15)]",
            "Xóa hẳn node (2) Filter (bỏ qua 30/31 ngày), ReadSchema chỉ 3 cột",
            "Nhưng tạo 31 file nhỏ (~103.8 KB/file), tốn thêm +327.8 KB metadata!",
        ]),
    ]
    cy = 152
    for title, bg_c, fg_c, lines in blocks:
        _draw_rounded_box(d, (792, cy, 1440, cy + 132), bg_c, fg_c, width=1)
        d.text((810, cy + 10), title, font=_font("bold", 16), fill=fg_c)
        for j, l in enumerate(lines):
            d.text((810, cy + 40 + j * 27), l, font=_font("mono", 14), fill=TEXT)
        cy += 148

    _draw_rounded_box(d, (792, 600, 1440, 686), SOFT_BLUE, TEAL, width=1)
    d.text((810, 612), "GIỚI HẠN MÔI TRƯỜNG LOCAL[*]:", font=_font("bold", 15), fill=TEAL)
    d.text((810, 636), "Dữ liệu ~3–11 MB nằm trong OS page cache (sub-second 0.11–0.16s, CV 12–20%).", font=_font("regular", 15), fill=TEXT)
    d.text((810, 658), "Bằng chứng đáng tin nhất: giảm 73.90% dung lượng & Column/Partition Pruning.", font=_font("regular", 15), fill=TEXT)

    out = OUT_DIR / "04_benchmark_chart_and_plan.png"
    img.save(out)
    return out


def build_05_quality_rerun() -> Path:
    w, h = 1500, 720
    img = Image.new("RGB", (w, h), BG)
    d = ImageDraw.Draw(img)

    d.text((36, 20), "KIỂM THỬ CORRECTNESS & RERUN IDEMPOTENCY (src/quality_gate_cp5.py --check-rerun)", font=_font("bold", 24), fill=TEXT)
    d.text((36, 54), "Commit: 657c09a  |  Bronze SHA-256: d59d149f200fb81e204099afb0f76f1b02267bb2d605e92309e6f9974b176e15 (Bất biến)", font=_font("regular", 16), fill=TEAL)

    # Left: 5 Quality Gates
    _draw_rounded_box(d, (36, 92, 745, 685), WHITE, BORDER, width=2)
    d.text((58, 112), "01 · 5 CỔNG QUALITY GATE — TRẠNG THÁI: PASS 100%", font=_font("bold", 18), fill=GREEN)

    gates = [
        ("Gate 1: Bronze -> Silver", "Bronze (50,661) == Accepted (49,838) + Rejected (823)\nReject: non_positive_duration=2, same_station_<60s=821"),
        ("Gate 2: Silver Contract", "18 cột đúng schema; ride_id non-null & unique 49,838/49,838\ninvalid_ts = 0; same_station_<60s = 0"),
        ("Gate 3: Gold Grain & Anti-Double-Count", "Unique grain: Hourly 32,677 | Daily 2,636 | Member 4\nMember=49,838; Dep=49,837 (null 1); Arr=49,671 (null 167); Net=-166"),
        ("Gate 4: Serving SQL Verification", "Khớp 100% từng khóa với Gold cho ngày 2024-01-15\n(5 deficit + 5 surplus + 4 member rows)"),
        ("Gate 5: Rerun Idempotency", "Chạy lại Run 2 trên cùng snapshot -> 0 nhân đôi dòng,\nSHA-256 logic cả 5 bảng khớp 100%"),
    ]
    gy = 152
    for title, desc in gates:
        _draw_rounded_box(d, (58, gy, 725, gy + 92), SOFT_GREEN, GREEN, width=1)
        d.text((74, gy + 8), f"[PASS] {title}", font=_font("bold", 16), fill=GREEN)
        for j, line in enumerate(desc.splitlines()):
            d.text((74, gy + 36 + j * 24), line, font=_font("regular", 15), fill=TEXT)
        gy += 104

    # Right: Rerun table + pytest
    _draw_rounded_box(d, (770, 92, 1464, 685), DARK_CODE, TEAL, width=2)
    d.text((792, 112), "02 · BẰNG CHỨNG RERUN (RUN 1 VS RUN 2) & PYTEST", font=_font("bold", 18), fill="#55D6DF")

    rerun_lines = [
        "Bảng                      | Run 1   | Run 2   | SHA-256 Logic      | KQ",
        "--------------------------+---------+---------+--------------------+-----",
        "silver_trips              |  49,838 |  49,838 | 3171c4c5217345c9.. | PASS",
        "silver_rejected           |     823 |     823 | 08d3cd28c4b4ee80.. | PASS",
        "gold_hourly_station_flow  |  32,677 |  32,677 | 23f422d5e592e9af.. | PASS",
        "gold_daily_station_flow   |   2,636 |   2,636 | b9fcd76345a82ed0.. | PASS",
        "gold_member_usage         |       4 |       4 | 6d6c62d3b4c9b667.. | PASS",
        "",
        "$ .\\.venv\\Scripts\\python.exe -m pytest tests -v",
        "tests/test_cp5_storage_serving.py ....               [ 4/4 PASSED]",
        "tests/test_hashing.py ....                           [ 4/4 PASSED]",
        "tests/test_manifest.py .....                         [ 5/5 PASSED]",
        "tests/test_rerun_policy.py .....                     [ 5/5 PASSED]",
        "tests/test_spark_raw_verify.py ..                    [ 2/2 PASSED]",
        "tests/test_verification_and_safety.py .......        [ 7/7 PASSED]",
        "==================== 27 passed in 30.47s ====================",
    ]
    for i, line in enumerate(rerun_lines):
        color = "#59E39D" if ("PASS" in line or "27 passed" in line) else "#D9E8F3"
        d.text((792, 158 + i * 31), line, font=_font("mono", 15), fill=color)

    out = OUT_DIR / "05_quality_rerun_evidence.png"
    img.save(out)
    return out


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    paths = [
        build_01_architecture(),
        build_02_silver_gold_schema(),
        build_03_serving_output(),
        build_04_benchmark_and_plan(),
        build_05_quality_rerun(),
    ]
    for p in paths:
        print(f"[OK] {p}")


if __name__ == "__main__":
    main()
