"""Rebuild File 1 PPTX preserving its exact slide backgrounds with larger, readable typography."""

from __future__ import annotations

import subprocess
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_FILE1 = Path(r"C:\Users\Administrator\Downloads\Báo cáo Checkpoint 5 - Citi Bike StationPulse.pptx")
OUT_PPTX = PROJECT_ROOT / "reports" / "Bao_Cao_Checkpoint5_CitiBike_StationPulse_Chuan.pptx"
OUT_PDF = PROJECT_ROOT / "reports" / "Bao_Cao_Checkpoint5_CitiBike_StationPulse_Chuan.pdf"

FONT_UI = "Segoe UI"
FONT_MONO = "Consolas"

NAVY = "0F172A"
DARK_CARD = "1E293B"
DARK_BORDER = "334155"
LIGHT_BG = "F8FAFC"
WHITE = "FFFFFF"
CARD_BORDER = "CBD5E1"
CARD_BORDER_LIGHT = "E2E8F0"
SKY = "38BDF8"
BLUE = "0284C7"
BLUE_DARK = "1E3A8A"
BLUE_SOFT = "EFF6FF"
EMERALD = "059669"
EMERALD_DARK = "065F46"
EMERALD_SOFT = "ECFDF5"
AMBER = "D97706"
AMBER_LIGHT = "FBBF24"
RED = "DC2626"
RED_SOFT = "FEF2F2"
SLATE_900 = "0F172A"
SLATE_800 = "1E293B"
SLATE_700 = "334155"
SLATE_600 = "475569"
SLATE_400 = "94A3B8"
SLATE_300 = "CBD5E1"
SLATE_200 = "E2E8F0"
SLATE_100 = "F1F5F9"


def _rgb(hex_str: str) -> RGBColor:
    h = hex_str.lstrip("#")
    return RGBColor(int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16))


def _clear_slide_shapes(slide) -> None:
    """Remove all shapes on a slide while keeping slide.background intact."""
    for sh in list(slide.shapes):
        sp = sh._element
        sp.getparent().remove(sp)


def _add_rect(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    fill: str,
    border: str | None = None,
    border_pt: float = 1.0,
    rounded: bool = True,
):
    shape_type = MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE
    sh = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    if rounded and len(sh.adjustments) > 0:
        sh.adjustments[0] = 0.04
    sh.fill.solid()
    sh.fill.fore_color.rgb = _rgb(fill)
    if border:
        sh.line.color.rgb = _rgb(border)
        sh.line.width = Pt(border_pt)
    else:
        sh.line.fill.background()
    sh.shadow.inherit = False
    return sh


def _add_text(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    text: str = "",
    font_name: str = FONT_UI,
    size: float = 13,
    bold: bool = False,
    color: str = SLATE_800,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    valign: MSO_ANCHOR = MSO_ANCHOR.TOP,
):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = valign
    tf.margin_left = Inches(0.04)
    tf.margin_right = Inches(0.04)
    tf.margin_top = Inches(0.02)
    tf.margin_bottom = Inches(0.02)
    if text:
        p = tf.paragraphs[0]
        p.alignment = align
        r = p.add_run()
        r.text = text
        r.font.name = font_name
        r.font.size = Pt(size)
        r.font.bold = bold
        r.font.color.rgb = _rgb(color)
    return tf


def _append_rich_para(
    tf,
    segments: list[tuple[str, bool, str]],
    size: float = 13,
    font_name: str = FONT_UI,
    space_before: float = 7,
    first: bool = False,
) -> None:
    p = tf.paragraphs[0] if first else tf.add_paragraph()
    p.space_before = Pt(0 if first else space_before)
    p.space_after = Pt(2)
    for txt, is_bold, col in segments:
        r = p.add_run()
        r.text = txt
        r.font.name = font_name
        r.font.size = Pt(size)
        r.font.bold = is_bold
        r.font.color.rgb = _rgb(col)


def _add_slide_header(
    slide,
    title: str,
    subtitle: str,
    right_tag: str = "CHECKPOINT 5 · BÁO CÁO NHÓM 11",
    dark: bool = False,
) -> None:
    title_col = LIGHT_BG if dark else SLATE_900
    tag_col = SKY if dark else BLUE
    sub_col = SLATE_400 if dark else SLATE_600
    line_col = DARK_BORDER if dark else SLATE_200

    _add_text(slide, 0.60, 0.30, 8.8, 0.50, title, size=26, bold=True, color=title_col)
    _add_text(slide, 9.20, 0.40, 3.53, 0.30, right_tag, size=11.5, bold=True, color=tag_col, align=PP_ALIGN.RIGHT)
    _add_rect(slide, 0.60, 0.85, 12.13, 0.02, line_col, rounded=False)
    _add_text(slide, 0.60, 0.90, 12.13, 0.34, subtitle, size=12, bold=False, color=sub_col)


def _style_cell(
    cell,
    text: str,
    bg: str,
    fg: str,
    bold: bool = False,
    size: float = 11,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    font_name: str = FONT_UI,
) -> None:
    cell.fill.solid()
    cell.fill.fore_color.rgb = _rgb(bg)
    cell.vertical_anchor = MSO_ANCHOR.MIDDLE
    cell.margin_left = Inches(0.07)
    cell.margin_right = Inches(0.07)
    cell.margin_top = Inches(0.03)
    cell.margin_bottom = Inches(0.03)
    p = cell.text_frame.paragraphs[0]
    p.alignment = align
    r = p.add_run()
    r.text = text
    r.font.name = font_name
    r.font.size = Pt(size)
    r.font.bold = bold
    r.font.color.rgb = _rgb(fg)


def build_slide_1_cover(slide) -> None:
    _clear_slide_shapes(slide)
    _add_text(slide, 0.70, 0.50, 11.9, 0.34, "BIG DATA · BUỔI 12 · CHECKPOINT 5", size=13, bold=True, color=SKY)
    _add_text(slide, 0.70, 0.92, 11.9, 0.82, "Đồ Án 5: Citi Bike StationPulse", size=42, bold=True, color=LIGHT_BG)
    _add_text(
        slide,
        0.70,
        1.82,
        11.9,
        0.42,
        "Storage & Serving — Lưu đúng nơi · Truy vấn đúng phần · Kiểm chứng kết quả",
        size=17.5,
        bold=False,
        color=SLATE_400,
    )
    _add_rect(slide, 0.70, 2.36, 11.93, 0.02, DARK_CARD, rounded=False)

    # Left: Group & members
    _add_rect(slide, 0.70, 2.66, 0.78, 0.06, BLUE, rounded=False)
    _add_text(slide, 0.70, 2.86, 2.6, 0.38, "NHÓM THỰC HIỆN", size=15.5, bold=True, color=SKY)
    _add_text(slide, 3.35, 2.78, 3.2, 0.50, "Nhóm 11", size=26, bold=True, color=LIGHT_BG)

    _add_text(slide, 0.70, 3.55, 2.6, 0.38, "THÀNH VIÊN NHÓM", size=15.5, bold=True, color=SKY)
    tf_mem = _add_text(slide, 3.35, 3.52, 3.7, 3.4)
    members = ["•  Lê Văn Sĩ", "•  Đinh Thiện Bản", "•  Hồ Thị Quỳnh Uyên", "•  Hà Thị Ngọc", "•  Phan Phước Doanh"]
    for idx, m in enumerate(members):
        _append_rich_para(tf_mem, [(m, False, SLATE_200)], size=19, space_before=12, first=(idx == 0))

    # Right: Project & repo metadata card
    _add_rect(slide, 7.10, 2.66, 5.53, 4.18, DARK_CARD, border=DARK_BORDER, border_pt=1.0, rounded=False)
    _add_rect(slide, 7.10, 2.66, 5.53, 0.08, BLUE, rounded=False)
    _add_text(slide, 7.36, 2.90, 5.0, 0.36, "THÔNG TIN DỰ ÁN & BẰNG CHỨNG", size=14, bold=True, color=SKY)
    tf_meta = _add_text(slide, 7.36, 3.36, 5.05, 3.35)
    meta_rows = [
        ("• Repository: ", "github.com/Cayder123/CitiBike-StationPulse"),
        ("• Commit: ", "657c09a (nhánh main, kế thừa CP4)"),
        ("• Snapshot: ", "JC-202401 (50,661 dòng | 1.88 MB)"),
        ("• SHA-256 Bronze: ", "d59d149f200fb81e...4b176e15"),
        ("• Kiến trúc: ", "Bronze ZIP → Silver/Gold Parquet → SQL"),
        ("• Môi trường: ", "Python 3.12 · JDK 21 · PySpark 3.5.10"),
    ]
    for idx, (k, v) in enumerate(meta_rows):
        _append_rich_para(tf_meta, [(k, True, LIGHT_BG), (v, False, SLATE_300)], size=14, space_before=12, first=(idx == 0))


def build_slide_2_architecture(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "01 · Kiến trúc lưu trữ",
        "Nhóm 11  |  Đề tài: CitiBike-StationPulse (Storage & Serving)  |  Commit: 657c09a",
        right_tag="CHECKPOINT 5 · BÁO CÁO NHÓM 11",
    )

    _add_text(slide, 0.60, 1.28, 12.1, 0.32, "01 · SƠ ĐỒ LUỒNG DỮ LIỆU BRONZE → SILVER → GOLD → SERVING", size=13.5, bold=True, color=SLATE_600)

    stages = [
        {
            "x": 0.60, "bg": WHITE, "bd": CARD_BORDER, "accent": AMBER, "tag": "BRONZE (IMMUTABLE)", "tag_col": AMBER,
            "title": "Raw ZIP + Manifest", "title_col": SLATE_900, "body_col": SLATE_700,
            "lines": [
                "JC-202401-tripdata.csv.zip",
                "• 50,661 dòng | 1,883,296 B",
                "• SHA-256: d59d149f...",
                "• Bất biến, không ghi đè gốc",
            ],
        },
        {
            "x": 3.74, "bg": WHITE, "bd": CARD_BORDER, "accent": BLUE, "tag": "SILVER (CLEAN)", "tag_col": BLUE,
            "title": "Parquet Chuẩn hóa", "title_col": SLATE_900, "body_col": SLATE_700,
            "lines": [
                "citibike_trips/ (Snappy)",
                "• 49,838 dòng (2 files, 2.89 MB)",
                "• Unpartitioned coalesce(2)",
                "• + 823 Rejected (1 file, 35.7 KB)",
            ],
        },
        {
            "x": 6.88, "bg": WHITE, "bd": CARD_BORDER, "accent": EMERALD, "tag": "GOLD (KPI MART)", "tag_col": EMERALD,
            "title": "3 Bảng Grain Rõ", "title_col": SLATE_900, "body_col": SLATE_700,
            "lines": [
                "data/gold/*.parquet (~244 KB)",
                "• hourly_station_flow (32,677)",
                "• daily_station_flow (2,636)",
                "• gold_member_usage (4 rows)",
            ],
        },
        {
            "x": 10.02, "bg": NAVY, "bd": BLUE, "accent": SKY, "tag": "SERVING", "tag_col": SKY,
            "title": "Spark SQL Layer", "title_col": LIGHT_BG, "body_col": SLATE_300,
            "lines": [
                "src/serving_query.py",
                "• Đọc trực tiếp Gold Parquet",
                "• Top 5 trạm thiếu / dư xe",
                "• Member vs Casual theo ngày",
            ],
        },
    ]

    for idx, st in enumerate(stages):
        _add_rect(slide, st["x"], 1.64, 2.71, 2.34, st["bg"], border=st["bd"], border_pt=1.2, rounded=False)
        _add_rect(slide, st["x"], 1.64, 2.71, 0.07, st["accent"], rounded=False)
        _add_text(slide, st["x"] + 0.14, 1.78, 2.43, 0.26, st["tag"], size=11.5, bold=True, color=st["tag_col"])
        _add_text(slide, st["x"] + 0.14, 2.06, 2.43, 0.36, st["title"], size=16, bold=True, color=st["title_col"])
        tf = _add_text(slide, st["x"] + 0.14, 2.46, 2.43, 1.46)
        for l_idx, line in enumerate(st["lines"]):
            _append_rich_para(tf, [(line, l_idx == 0, st["body_col"])], size=11.5, space_before=5, first=(l_idx == 0))

        if idx < 3:
            ax = st["x"] + 2.75
            arr = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(ax), Inches(2.70), Inches(0.35), Inches(0.22))
            arr.fill.solid()
            arr.fill.fore_color.rgb = _rgb(BLUE)
            arr.line.fill.background()

    _add_text(slide, 0.60, 4.18, 12.1, 0.32, "02 · LỰA CHỌN CÔNG NGHỆ, WORKLOAD & PHƯƠNG ÁN THAY THẾ", size=13.5, bold=True, color=SLATE_600)

    decisions = [
        (
            0.60,
            "Công nghệ cốt lõi",
            "Apache Spark 3.5.10 + Parquet (Snappy) không partition (coalesce 2) cho Silver; 3 bảng Gold Parquet có grain riêng; Serving bằng Spark SQL.",
        ),
        (
            4.75,
            "Đặc thù Workload",
            "Batch ETL trên 50,661 dòng (JC-202401), lọc ngày & gom nhóm trạm. Parquet giảm 73.90% dung lượng (2.89 MB vs 11.08 MB CSV).",
        ),
        (
            8.90,
            "Phương án thay thế & Đánh đổi",
            "Tránh CSV (quét tuần tự, tốn đĩa 3.8×). Chưa cần MongoDB/PostgreSQL vì Gold chỉ ~244 KB; tách DB khi tải tăng 100×.",
        ),
    ]
    for dx, dtitle, dbody in decisions:
        _add_rect(slide, dx, 4.54, 3.83, 2.34, WHITE, border=CARD_BORDER_LIGHT, border_pt=1.0, rounded=False)
        _add_rect(slide, dx, 4.54, 3.83, 0.07, BLUE, rounded=False)
        _add_text(slide, dx + 0.16, 4.74, 3.51, 0.38, dtitle, size=16, bold=True, color=BLUE)
        _add_text(slide, dx + 0.16, 5.18, 3.51, 1.58, dbody, size=13.5, bold=False, color=SLATE_700)

    _add_text(slide, 0.60, 7.05, 11.0, 0.28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE", size=10.5, color=SLATE_400)
    _add_text(slide, 11.8, 7.05, 0.93, 0.28, "01", size=10.5, bold=True, color=SLATE_600, align=PP_ALIGN.RIGHT)


def build_slide_3_silver_gold(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "02 · Thiết kế dữ liệu Silver & Gold",
        "Snapshot: JC-202401 (50,661 dòng, SHA-256: d59d149f...) | Làm sạch: dedupe ride_id, ended_at > started_at, loại chuyến cùng trạm < 60s",
    )

    # Left Card: Silver
    _add_rect(slide, 0.60, 1.32, 5.93, 5.58, LIGHT_BG, border=CARD_BORDER_LIGHT, border_pt=1.0, rounded=False)
    _add_rect(slide, 0.60, 1.32, 5.93, 0.07, BLUE, rounded=False)
    _add_text(slide, 0.84, 1.48, 5.45, 0.28, "01 · TẦNG SILVER (data/silver/citibike_trips/)", size=12, bold=True, color=BLUE)
    _add_text(slide, 0.84, 1.78, 5.45, 0.38, "Dữ liệu chuyến đi chuẩn hóa (18 cột)", size=18, bold=True, color=SLATE_900)

    tf_s = _add_text(slide, 0.84, 2.24, 5.45, 3.55)
    silver_items = [
        ("• Grain: ", "1 dòng = 1 chuyến đi hợp lệ duy nhất theo ride_id (49,838 / 49,838 unique)."),
        ("• Schema: ", "started_at/ended_at (Timestamp), ride_date (Date), ride_hour (Int), day_type, duration_sec (Long > 0)."),
        ("• Null policy: ", "Giữ 1 chuyến null start_station_id & 167 chuyến null end_station_id (không tự bịa trạm)."),
        ("• Layout: ", "Parquet Snappy unpartitioned coalesce(2) → 2 file (2,890,967 B, ~1.45 MB/file), tránh small-file."),
    ]
    for idx, (k, v) in enumerate(silver_items):
        _append_rich_para(tf_s, [(k, True, SLATE_900), (v, False, SLATE_700)], size=13.5, space_before=10, first=(idx == 0))

    _add_rect(slide, 0.84, 5.88, 5.45, 0.84, BLUE_SOFT, border="BFDBFE", border_pt=1.0)
    _add_text(
        slide,
        0.98,
        5.94,
        5.17,
        0.72,
        "Rejected (citibike_trips_rejected/): 823 dòng (1 file, 35,701 B)\n• non_positive_duration: 2 dòng  |  same_station_under_1min: 821 dòng",
        size=11.5,
        bold=True,
        color=BLUE_DARK,
        valign=MSO_ANCHOR.MIDDLE,
    )

    # Right Card: Gold
    _add_rect(slide, 6.80, 1.32, 5.93, 5.58, LIGHT_BG, border=CARD_BORDER_LIGHT, border_pt=1.0, rounded=False)
    _add_rect(slide, 6.80, 1.32, 5.93, 0.07, EMERALD, rounded=False)
    _add_text(slide, 7.04, 1.48, 5.45, 0.28, "02 · TẦNG GOLD (data/gold/*.parquet)", size=12, bold=True, color=EMERALD)
    _add_text(slide, 7.04, 1.78, 5.45, 0.38, "3 Bảng KPI theo Grain & Hợp đồng rõ ràng", size=18, bold=True, color=SLATE_900)

    tf_g = _add_text(slide, 7.04, 2.24, 5.45, 3.55)
    gold_items = [
        ("• gold_hourly_station_flow: ", "Grain (station_id, ride_date, ride_hour) → 32,677 dòng | 222,537 B."),
        ("• gold_daily_station_flow: ", "Grain (station_id, ride_date) → 2,636 dòng | 19,493 B."),
        ("• gold_member_usage: ", "Grain (member_casual, day_type) → 4 dòng | 2,056 B (SUM = 49,838)."),
        ("• Công thức & Đối soát: ", "net_flow = arrivals - departures (49,671 - 49,837 = -166); broadcast join 127 trạm unique."),
    ]
    for idx, (k, v) in enumerate(gold_items):
        _append_rich_para(tf_g, [(k, True, SLATE_900), (v, False, SLATE_700)], size=13.5, space_before=10, first=(idx == 0))

    _add_rect(slide, 7.04, 5.88, 5.45, 0.84, EMERALD_SOFT, border="A7F3D0", border_pt=1.0)
    _add_text(
        slide,
        7.18,
        5.94,
        5.17,
        0.72,
        "Sample HB102 (2024-01-01): dep=73, arr=41, net=-32\nSample member/weekday: 34,136 (68.49%) | avg=470.59s",
        font_name=FONT_MONO,
        size=11.0,
        bold=False,
        color=EMERALD_DARK,
        valign=MSO_ANCHOR.MIDDLE,
    )

    _add_text(slide, 0.60, 7.05, 11.0, 0.28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE", size=10.5, color=SLATE_400)
    _add_text(slide, 11.8, 7.05, 0.93, 0.28, "02", size=10.5, bold=True, color=SLATE_600, align=PP_ALIGN.RIGHT)


def build_slide_4_serving(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "03 · Serving Query & Kết quả thực tế",
        "Người dùng: Đội điều phối xe & Product | Snapshot: JC-202401 | Filter: ride_date = '2024-01-15' | TS: 2026-12-16 01:35:34 UTC",
    )

    _add_text(slide, 0.60, 1.28, 5.95, 0.30, "01 · SPARK SQL SERVING QUERY (src/serving_query.py)", size=12, bold=True, color=SLATE_600)
    _add_text(slide, 6.75, 1.28, 5.98, 0.30, "02 · KẾT QUẢ THẬT (reports/serving_output_sample.md)", size=12, bold=True, color=SLATE_600)

    # Left: Dark SQL panel (12.8pt Consolas, clean spacing, single copy!)
    _add_rect(slide, 0.60, 1.62, 5.95, 5.28, NAVY, border=DARK_CARD, border_pt=1.0)
    sql_text = (
        "-- Query 1A: Top 5 Trạm Thiếu Xe (Đội điều phối)\n"
        "SELECT station_id, station_name,\n"
        "       departures, arrivals, net_flow\n"
        "FROM gold_daily_station_flow\n"
        "WHERE ride_date = DATE '2024-01-15'\n"
        "ORDER BY net_flow ASC, departures DESC\n"
        "LIMIT 5;\n\n"
        "-- Query 2: Hành Vi Người Dùng (Product)\n"
        "SELECT member_casual, day_type,\n"
        "       total_trips, pct_of_total_trips,\n"
        "       avg_duration_sec,\n"
        "       ROUND(avg_duration_sec/60.0, 2) AS avg_min\n"
        "FROM gold_member_usage\n"
        "ORDER BY member_casual ASC, day_type ASC;"
    )
    _add_text(slide, 0.80, 1.84, 5.58, 4.90, sql_text, font_name=FONT_MONO, size=12.8, bold=False, color=SKY)

    # Right: Output Card with 2 clean native PowerPoint tables
    _add_rect(slide, 6.75, 1.62, 5.98, 5.28, WHITE, border=CARD_BORDER, border_pt=1.0)

    _add_text(slide, 6.95, 1.74, 5.58, 0.28, "Query 1A — Top 5 Trạm Thiếu Xe 2024-01-15 (Đơn vị: chuyến)", size=12, bold=True, color=RED)
    t1_shape = slide.shapes.add_table(6, 5, Inches(6.95), Inches(2.06), Inches(5.58), Inches(2.00))
    t1 = t1_shape.table
    t1_widths = [0.85, 2.57, 0.72, 0.72, 0.72]
    for ci, cw in enumerate(t1_widths):
        t1.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Mã", "Tên trạm", "Đi", "Đến", "Net"]):
        _style_cell(t1.cell(0, ci), htxt, NAVY, LIGHT_BG, bold=True, size=10.5, align=PP_ALIGN.CENTER if ci != 1 else PP_ALIGN.LEFT)
    t1_rows = [
        ("JC115", "Grove St PATH", "67", "46", "-21"),
        ("HB202", "14 St Ferry - Shipyard Ln", "22", "10", "-12"),
        ("JC009", "Hamilton Park", "34", "26", "-8"),
        ("HB402", "Madison St & 1 St", "26", "18", "-8"),
        ("JC057", "Riverview Park", "11", "5", "-6"),
    ]
    for ri, row_vals in enumerate(t1_rows, start=1):
        bg = WHITE if ri % 2 == 1 else LIGHT_BG
        for ci, val in enumerate(row_vals):
            col = RED if ci == 4 else SLATE_800
            _style_cell(t1.cell(ri, ci), val, bg, col, bold=(ci in (0, 4)), size=10.5, align=PP_ALIGN.CENTER if ci != 1 else PP_ALIGN.LEFT)

    _add_text(slide, 6.95, 4.16, 5.58, 0.28, "Query 2 — Hành Vi & Tỷ Trọng (chuyến, %, giây)", size=12, bold=True, color=BLUE)
    t2_shape = slide.shapes.add_table(5, 5, Inches(6.95), Inches(4.48), Inches(5.58), Inches(1.74))
    t2 = t2_shape.table
    t2_widths = [0.98, 1.02, 1.08, 0.98, 1.52]
    for ci, cw in enumerate(t2_widths):
        t2.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Nhóm", "Ngày", "Số chuyến", "Tỷ trọng", "TB giây (phút)"]):
        _style_cell(t2.cell(0, ci), htxt, BLUE, WHITE, bold=True, size=10.5, align=PP_ALIGN.CENTER)
    t2_rows = [
        ("member", "weekday", "34,136", "68.49%", "470.59s (7.84m)"),
        ("member", "weekend", "7,878", "15.81%", "484.30s (8.07m)"),
        ("casual", "weekday", "5,649", "11.33%", "766.97s (12.78m)"),
        ("casual", "weekend", "2,175", "4.36%", "882.33s (14.71m)"),
    ]
    for ri, row_vals in enumerate(t2_rows, start=1):
        bg = WHITE if ri % 2 == 1 else LIGHT_BG
        for ci, val in enumerate(row_vals):
            _style_cell(t2.cell(ri, ci), val, bg, SLATE_800, bold=(ci == 2), size=10.5, align=PP_ALIGN.CENTER)

    _add_text(
        slide,
        6.95,
        6.32,
        5.58,
        0.48,
        "Query 1B Top dư xe (2024-01-15): HB102, JC066, HB103, JC110 (+6), HB409 (+5)\nNguồn: data/gold/*.parquet · Truy vấn trực tiếp qua Spark SQL",
        size=10.5,
        bold=True,
        color=EMERALD,
    )

    _add_text(slide, 0.60, 7.05, 11.0, 0.28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE", size=10.5, color=SLATE_400)
    _add_text(slide, 11.8, 7.05, 0.93, 0.28, "03", size=10.5, bold=True, color=SLATE_600, align=PP_ALIGN.RIGHT)


def build_slide_5_benchmark(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "04 · Benchmark: CSV vs Parquet vs Partition",
        "Win 11, Python 3.12.10, JDK 21, Spark 3.5.10 (local[*], shuffle=4) | Query lọc 2024-01-15 (146 rows) | no_cache | 1 warm-up + 5 lượt luân phiên",
    )

    _add_text(slide, 0.60, 1.28, 8.2, 0.30, "01 · KẾT QUẢ BENCHMARK THỰC TẾ (reports/benchmark_cp5.csv)", size=12.5, bold=True, color=SLATE_600)

    tb_shape = slide.shapes.add_table(4, 5, Inches(0.60), Inches(1.64), Inches(8.28), Inches(2.42))
    tb = tb_shape.table
    widths = [2.05, 2.08, 0.78, 1.65, 1.72]
    for ci, cw in enumerate(widths):
        tb.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Định dạng", "Dung lượng (Bytes)", "File", "Median (5 runs)", "So với CSV"]):
        _style_cell(tb.cell(0, ci), htxt, NAVY, LIGHT_BG, bold=True, size=11, align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT)

    bench_rows = [
        ("1. CSV (none)", "11,077,511 (10.56 MB)", "2", "0.1622s (CV 20%)", "0.00% | 1.00x"),
        ("2. Parquet (Snappy)", "2,890,997 (2.76 MB)", "2", "0.1221s (CV 13%)", "-73.90% | 1.33x"),
        ("3. Parquet Part. (ngày)", "3,218,755 (3.07 MB)", "31", "0.1166s (CV 12%)", "-70.94% | 1.39x"),
    ]
    for ri, row_vals in enumerate(bench_rows, start=1):
        bg = BLUE_SOFT if ri == 2 else (WHITE if ri == 1 else LIGHT_BG)
        for ci, val in enumerate(row_vals):
            fg = BLUE if (ri == 2 and ci in (0, 4)) else (EMERALD if (ri == 3 and ci == 4) else SLATE_800)
            _style_cell(tb.cell(ri, ci), val, bg, fg, bold=(ci in (0, 4) or ri == 2), size=11, align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT)

    # Top-right: Highlight Stat Card
    _add_rect(slide, 9.08, 1.64, 3.65, 2.42, BLUE_SOFT, border="BFDBFE", border_pt=1.0)
    _add_text(slide, 9.22, 1.78, 3.37, 0.28, "HIỆU QUẢ NÉN PARQUET (CHỌN)", size=11.5, bold=True, color=BLUE, align=PP_ALIGN.CENTER)
    _add_text(slide, 9.22, 2.10, 3.37, 0.88, "-73.90%", size=46, bold=True, color=SLATE_900, align=PP_ALIGN.CENTER)
    _add_text(
        slide,
        9.20,
        3.04,
        3.41,
        0.92,
        "2.89 MB vs 11.08 MB CSV | 1.33x median\nGiữ 2 file (~1.45 MB/file), tránh 31 small files\n(+327.8 KB overhead khi partition ngày)",
        size=11.5,
        bold=False,
        color=SLATE_700,
        align=PP_ALIGN.CENTER,
    )

    _add_text(slide, 0.60, 4.26, 12.1, 0.30, "02 · PHÂN TÍCH EXECUTION PLAN (reports/explain_cp5_*.txt) & GIỚI HẠN", size=12.5, bold=True, color=SLATE_600)

    cards = [
        (
            0.60,
            BLUE,
            "ReadSchema & PushedFilters",
            "Parquet dùng Batched: true; ReadSchema chỉ đọc 4/18 cột (Column Pruning) và đẩy EqualTo(ride_date, 2024-01-15) xuống reader.",
        ),
        (
            4.75,
            EMERALD,
            "PartitionFilters",
            "Partition theo ride_date xóa hẳn node Filter (bỏ qua 30/31 ngày), nhưng trên 49.8k dòng tạo 31 file nhỏ (~103.8 KB/file).",
        ),
        (
            8.90,
            AMBER,
            "Giới hạn local[*]",
            "Dữ liệu 3–11 MB nằm trong OS page cache nên runtime sub-second (0.11–0.16s). Bằng chứng vững nhất: -73.90% bytes & Plan.",
        ),
    ]
    for cx, accent, ctitle, cbody in cards:
        _add_rect(slide, cx, 4.62, 3.83, 2.28, LIGHT_BG, border=CARD_BORDER_LIGHT, border_pt=1.0, rounded=False)
        _add_rect(slide, cx, 4.62, 3.83, 0.07, accent, rounded=False)
        _add_text(slide, cx + 0.16, 4.78, 3.51, 0.38, ctitle, size=16, bold=True, color=SLATE_900)
        _add_text(slide, cx + 0.16, 5.22, 3.51, 1.56, cbody, size=13.5, bold=False, color=SLATE_700)

    _add_text(slide, 0.60, 7.05, 11.0, 0.28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE", size=10.5, color=SLATE_400)
    _add_text(slide, 11.8, 7.05, 0.93, 0.28, "04", size=10.5, bold=True, color=SLATE_600, align=PP_ALIGN.RIGHT)


def build_slide_6_quality_rerun(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "05 · Kiểm thử Correctness & Rerun",
        "Commit: 657c09a  |  Bằng chứng: reports/quality_report_cp5.md  |  Bronze SHA-256: d59d149f200fb81e...4b176e15 (bất biến)",
    )

    # Left Card: Quality Gate
    _add_rect(slide, 0.60, 1.32, 5.93, 5.58, WHITE, border=CARD_BORDER, border_pt=1.0, rounded=False)
    _add_rect(slide, 0.60, 1.32, 5.93, 0.07, BLUE, rounded=False)
    _add_text(slide, 0.84, 1.48, 5.45, 0.28, "01 · QUALITY GATE (src/quality_gate_cp5.py)", size=12, bold=True, color=BLUE)
    _add_text(slide, 0.84, 1.78, 5.45, 0.38, "Đối soát 5 cổng chất lượng — PASS 100%", size=17.5, bold=True, color=SLATE_900)

    pills = [
        (0.84, SLATE_100, SLATE_600, SLATE_900, "INPUT (BRONZE)", "50,661 dòng"),
        (2.71, EMERALD_SOFT, EMERALD, EMERALD, "ACCEPTED (SILVER)", "49,838 dòng"),
        (4.58, RED_SOFT, RED, RED, "REJECTED", "823 dòng"),
    ]
    for px, pbg, pcol1, pcol2, p_lbl, p_val in pills:
        _add_rect(slide, px, 2.22, 1.72, 0.78, pbg)
        _add_text(slide, px + 0.05, 2.28, 1.62, 0.24, p_lbl, size=10.5, bold=True, color=pcol1, align=PP_ALIGN.CENTER)
        _add_text(slide, px + 0.05, 2.54, 1.62, 0.38, p_val, size=15.5, bold=True, color=pcol2, align=PP_ALIGN.CENTER)

    tf_q = _add_text(slide, 0.84, 3.12, 5.45, 3.65)
    q_bullets = [
        ("• Gate 1 (Reconcile): ", "50,661 == 49,838 + 823 (2 non_positive_duration, 821 < 60s cùng trạm)."),
        ("• Gate 2 (Silver): ", "18 cột đúng schema; ride_id non-null & unique 49,838/49,838; 0 lỗi."),
        ("• Gate 3 (Gold Grain): ", "Unique 100% — Hourly (32,677), Daily (2,636), Member (4)."),
        ("• Gate 3 (Anti-Double-Count): ", "Member=49,838; Dep=49,837 (1 null); Arr=49,671 (167 null); Net=-166."),
        ("• Gate 4 (Serving): ", "Truy vấn Spark SQL khớp 100% từng khóa với Gold ngày 2024-01-15."),
    ]
    for idx, (k, v) in enumerate(q_bullets):
        _append_rich_para(tf_q, [(k, True, SLATE_900), (v, False, SLATE_700)], size=12.5, space_before=8, first=(idx == 0))

    # Right Card: Rerun & Pytest
    _add_rect(slide, 6.80, 1.32, 5.93, 5.58, WHITE, border=CARD_BORDER, border_pt=1.0, rounded=False)
    _add_rect(slide, 6.80, 1.32, 5.93, 0.07, EMERALD, rounded=False)
    _add_text(slide, 7.04, 1.48, 5.45, 0.28, "02 · RERUN IDEMPOTENCY & PYTEST", size=12, bold=True, color=EMERALD)
    _add_text(slide, 7.04, 1.78, 5.45, 0.38, "Chạy lại 2 lần trên cùng snapshot JC-202401", size=17.5, bold=True, color=SLATE_900)

    tf_r = _add_text(slide, 7.04, 2.22, 5.45, 1.32)
    r_bullets = [
        ("• Cơ chế: ", "Controlled overwrite trên data/silver/ & data/gold/ (giữ Bronze bất biến, không append)."),
        ("• Rerun (--check-rerun): ", "So sánh SHA-256 logic cả 5 bảng giữa Run 1 và Run 2."),
    ]
    for idx, (k, v) in enumerate(r_bullets):
        _append_rich_para(tf_r, [(k, True, SLATE_900), (v, False, SLATE_700)], size=12.5, space_before=6, first=(idx == 0))

    tr_shape = slide.shapes.add_table(6, 4, Inches(7.04), Inches(3.48), Inches(5.45), Inches(1.94))
    tr = tr_shape.table
    tr_widths = [2.25, 0.88, 1.57, 0.75]
    for ci, cw in enumerate(tr_widths):
        tr.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Bảng", "Run1=2", "SHA-256 Logic", "KQ"]):
        _style_cell(tr.cell(0, ci), htxt, NAVY, LIGHT_BG, bold=True, size=10.5, align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT)
    rerun_rows = [
        ("silver_trips", "49,838", "3171c4c5217345..", "PASS"),
        ("silver_rejected", "823", "08d3cd28c4b4ee..", "PASS"),
        ("gold_hourly_station_flow", "32,677", "23f422d5e592e9..", "PASS"),
        ("gold_daily_station_flow", "2,636", "b9fcd76345a82e..", "PASS"),
        ("gold_member_usage", "4", "6d6c62d3b4c9b6..", "PASS"),
    ]
    for ri, rv in enumerate(rerun_rows, start=1):
        bg = WHITE if ri % 2 == 1 else LIGHT_BG
        for ci, val in enumerate(rv):
            fg = EMERALD if ci == 3 else SLATE_800
            _style_cell(
                tr.cell(ri, ci),
                val,
                bg,
                fg,
                bold=(ci == 3),
                size=10,
                align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT,
                font_name=FONT_MONO if ci in (0, 2) else FONT_UI,
            )

    _add_rect(slide, 7.04, 5.56, 5.45, 0.54, EMERALD_SOFT, border="A7F3D0", border_pt=1.0)
    _add_text(
        slide,
        7.12,
        5.60,
        5.29,
        0.46,
        "Pytest: 27/27 PASSED (test_cp5_storage_serving.py + 23 test nền)",
        size=12,
        bold=True,
        color=EMERALD_DARK,
        align=PP_ALIGN.CENTER,
        valign=MSO_ANCHOR.MIDDLE,
    )

    _add_rect(slide, 7.04, 6.20, 5.45, 0.54, BLUE_SOFT, border="BFDBFE", border_pt=1.0)
    _add_text(
        slide,
        7.12,
        6.24,
        5.29,
        0.46,
        "Kết luận: 0 nhân đôi dòng, Bronze SHA-256 bất biến giữa 2 lần chạy.",
        size=12,
        bold=True,
        color=BLUE_DARK,
        align=PP_ALIGN.CENTER,
        valign=MSO_ANCHOR.MIDDLE,
    )

    _add_text(slide, 0.60, 7.05, 11.0, 0.28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE", size=10.5, color=SLATE_400)
    _add_text(slide, 11.8, 7.05, 0.93, 0.28, "05", size=10.5, bold=True, color=SLATE_600, align=PP_ALIGN.RIGHT)


def build_slide_7_conclusion(slide) -> None:
    _clear_slide_shapes(slide)
    _add_slide_header(
        slide,
        "06 · Kết luận & Kế hoạch Buổi 13–14",
        "Repo: github.com/Cayder123/CitiBike-StationPulse  |  Hướng dẫn: README.md  |  Báo cáo: reports/checkpoint5.md",
        right_tag="NHÓM 11 · CITI BIKE STATIONPULSE",
        dark=True,
    )

    # Left dark card: Decision & Risk
    _add_rect(slide, 0.60, 1.44, 5.93, 4.92, DARK_CARD, border=DARK_BORDER, border_pt=1.2, rounded=False)
    _add_rect(slide, 0.60, 1.44, 5.93, 0.08, BLUE, rounded=False)
    _add_text(slide, 0.86, 1.66, 5.42, 0.28, "01 · DECISION & RỦI RO", size=12, bold=True, color=SKY)
    _add_text(slide, 0.86, 1.98, 5.42, 0.44, "Chốt Parquet Unpartitioned & Serving SQL", size=18, bold=True, color=LIGHT_BG)

    tf_d = _add_text(slide, 0.86, 2.52, 5.42, 3.70)
    d_items = [
        ("• Phương án giữ: ", "Bronze .csv.zip bất biến → Silver Parquet (Snappy) unpartitioned coalesce(2) → 3 bảng Gold → Serving Spark SQL.", SLATE_200),
        ("• Lý do chọn: ", "Giảm 73.90% dung lượng (2.89 MB vs 11.08 MB CSV), giữ 2 file (~1.45 MB/file) thay vì 31 file nhỏ, rerun khớp 100%.", SLATE_200),
        ("• Rủi ro & kiểm soát: ", "Overwrite local chưa có ACID như Delta Lake → kiểm tra sau mỗi lần chạy bằng quality_gate_cp5.py --check-rerun.", AMBER_LIGHT),
    ]
    for idx, (k, v, col) in enumerate(d_items):
        _append_rich_para(tf_d, [(k, True, col), (v, False, col)], size=14.2, space_before=13, first=(idx == 0))

    # Right dark card: Next action & Buoi 13-14
    _add_rect(slide, 6.80, 1.44, 5.93, 4.92, DARK_CARD, border=BLUE, border_pt=1.2, rounded=False)
    _add_rect(slide, 6.80, 1.44, 5.93, 0.08, EMERALD, rounded=False)
    _add_text(slide, 7.06, 1.66, 5.42, 0.28, "02 · NEXT ACTION & CẦU NỐI BUỔI 13–14", size=12, bold=True, color=SKY)
    _add_text(slide, 7.06, 1.98, 5.42, 0.44, "Tích hợp GBFS Streaming & Mở rộng 100×", size=18, bold=True, color=LIGHT_BG)

    tf_n = _add_text(slide, 7.06, 2.52, 5.42, 3.70)
    n_items = [
        ("• Cầu nối Buổi 13–14: ", "Kết nối GBFS realtime (src/ingest_gbfs.py, TTL 60s) → Kafka → Spark Structured Streaming (dedupe theo station_id, last_reported).", SLATE_200),
        ("• Giữ Output Contract: ", "Bảo toàn schema & grain bảng Gold (station_id, ride_date, ride_hour, net_flow) để Serving SQL chạy xuyên suốt.", SLATE_200),
        ("• Scale 100× & Phụ trách: ", "Chuyển Silver sang partitionBy('year','month') (64–128 MB/file) + Postgres/MongoDB Serving; Nhóm 11 thực hiện theo 3 luồng CP5.", SLATE_200),
    ]
    for idx, (k, v, col) in enumerate(n_items):
        _append_rich_para(tf_n, [(k, True, LIGHT_BG), (v, False, col)], size=14.2, space_before=13, first=(idx == 0))

    _add_rect(slide, 0.60, 6.56, 12.13, 0.02, DARK_CARD, rounded=False)
    _add_text(
        slide,
        0.60,
        6.72,
        11.0,
        0.34,
        "Cảm ơn Thầy/Cô và các bạn đã lắng nghe · Nhóm 11 sẵn sàng trả lời phản biện & demo trực tiếp!",
        size=13.5,
        color=SLATE_400,
    )
    _add_text(slide, 11.8, 6.72, 0.93, 0.34, "06", size=12, bold=True, color=SKY, align=PP_ALIGN.RIGHT)


def export_pdf_via_powerpoint(pptx_path: Path, pdf_path: Path) -> None:
    ps_script = f"""
$pp = New-Object -ComObject PowerPoint.Application
try {{
  $pres = $pp.Presentations.Open('{pptx_path.resolve()}', $true, $false, $false)
  $pres.SaveAs('{pdf_path.resolve()}', 32)
  $pres.Close()
}} finally {{
  $pp.Quit()
}}
"""
    subprocess.run(
        ["powershell", "-NoProfile", "-Command", ps_script],
        check=True,
        capture_output=True,
        text=True,
    )


def main() -> None:
    prs = Presentation(str(SOURCE_FILE1))
    builders = [
        build_slide_1_cover,
        build_slide_2_architecture,
        build_slide_3_silver_gold,
        build_slide_4_serving,
        build_slide_5_benchmark,
        build_slide_6_quality_rerun,
        build_slide_7_conclusion,
    ]
    for slide, fn in zip(prs.slides, builders):
        fn(slide)

    OUT_PPTX.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(OUT_PPTX))
    export_pdf_via_powerpoint(OUT_PPTX, OUT_PDF)
    print(f"[OK] Saved PPTX: {OUT_PPTX}")
    print(f"[OK] Saved PDF : {OUT_PDF}")


if __name__ == "__main__":
    main()
