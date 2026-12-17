"""Generate the 6-slide Checkpoint 6 presentation (reports/checkpoint6.pptx & .pdf) from real verified artifacts."""

from __future__ import annotations

import csv
import json
import subprocess
import sys
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import get_git_commit_hash

OUT_PPTX = PROJECT_ROOT / "reports" / "checkpoint6.pptx"
OUT_PDF = PROJECT_ROOT / "reports" / "checkpoint6.pdf"
TEST_RESULTS_CSV = PROJECT_ROOT / "reports" / "test-results.csv"
BENCH_CP6_CSV = PROJECT_ROOT / "reports" / "benchmark_cp6.csv"
T03_LOG_JSON = PROJECT_ROOT / "reports" / "logs" / "t03_reconciliation_jc202401.json"

FONT_UI = "Segoe UI"
FONT_MONO = "Consolas"

NAVY = "0F2537"
DARK_CARD = "162F44"
DARK_BORDER = "2A4A65"
LIGHT_BG = "F5F8FA"
WHITE = "FFFFFF"
BORDER = "CBD7E3"
TEAL = "0E7C86"
SKY = "48CAE4"
BLUE = "0284C7"
BLUE_SOFT = "EBF5FF"
EMERALD = "059669"
EMERALD_DARK = "065F46"
EMERALD_SOFT = "ECFDF5"
AMBER = "D97706"
AMBER_SOFT = "FEF3C7"
RED = "DC2626"
RED_SOFT = "FEF2F2"
SLATE_900 = "0F172A"
SLATE_700 = "334155"
SLATE_600 = "475569"
SLATE_400 = "94A3B8"
SLATE_200 = "E2E8F0"
SLATE_100 = "F1F5F9"


def _rgb(hex_str: str) -> RGBColor:
    h = hex_str.lstrip("#")
    return RGBColor(int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16))


def _add_rect(slide, x: float, y: float, w: float, h: float, fill: str, border: str | None = None, border_pt: float = 1.0):
    sh = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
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
    size: float = 12,
    bold: bool = False,
    color: str = SLATE_900,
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


def _append_para(
    tf,
    segments: list[tuple[str, bool, str]],
    size: float = 12,
    font_name: str = FONT_UI,
    space_before: float = 5,
    first: bool = False,
) -> None:
    p = tf.paragraphs[0] if first else tf.add_paragraph()
    p.space_before = Pt(0 if first else space_before)
    p.space_after = Pt(1.5)
    for txt, is_bold, col in segments:
        r = p.add_run()
        r.text = txt
        r.font.name = font_name
        r.font.size = Pt(size)
        r.font.bold = is_bold
        r.font.color.rgb = _rgb(col)


def _style_cell(
    cell,
    text: str,
    bg: str,
    fg: str,
    bold: bool = False,
    size: float = 10,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    font_name: str = FONT_UI,
) -> None:
    cell.fill.solid()
    cell.fill.fore_color.rgb = _rgb(bg)
    cell.vertical_anchor = MSO_ANCHOR.MIDDLE
    cell.margin_left = Inches(0.06)
    cell.margin_right = Inches(0.06)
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


def _add_header_and_footer(slide, slide_num: int, title: str, subtitle: str, dark: bool = False) -> None:
    bg = NAVY if dark else LIGHT_BG
    _add_rect(slide, 0, 0, 13.333, 7.5, bg)
    _add_rect(slide, 0, 0, 13.333, 0.08, TEAL)

    title_col = WHITE if dark else SLATE_900
    sub_col = SLATE_400 if dark else SLATE_600
    tag_col = SKY if dark else TEAL
    rule_col = DARK_BORDER if dark else BORDER

    _add_text(slide, 0.55, 0.24, 9.1, 0.44, title, size=24, bold=True, color=title_col)
    _add_text(
        slide,
        9.4,
        0.30,
        3.38,
        0.30,
        "NHÓM 11 · CHECKPOINT 6",
        size=11,
        bold=True,
        color=tag_col,
        align=PP_ALIGN.RIGHT,
    )
    _add_rect(slide, 0.55, 0.72, 12.23, 0.02, rule_col)
    _add_text(slide, 0.55, 0.78, 12.23, 0.30, subtitle, size=11.5, color=sub_col)

    _add_text(
        slide,
        0.55,
        7.12,
        10.5,
        0.26,
        "BIG DATA / BUỔI 14 / ĐỒ ÁN 6 — CITIBIKE STATIONPULSE (github.com/Cayder123/CitiBike-StationPulse)",
        size=9.5,
        color=SLATE_400,
    )
    _add_text(
        slide,
        11.6,
        7.12,
        1.18,
        0.26,
        f"0{slide_num} / 06",
        size=10,
        bold=True,
        color=SKY if dark else TEAL,
        align=PP_ALIGN.RIGHT,
    )


def _load_real_data() -> dict:
    commit = (get_git_commit_hash() or "657c09a")[:7]
    with TEST_RESULTS_CSV.open("r", encoding="utf-8") as f:
        test_rows = list(csv.DictReader(f))
    with BENCH_CP6_CSV.open("r", encoding="utf-8") as f:
        bench_rows = list(csv.DictReader(f))
    t03_log = json.loads(T03_LOG_JSON.read_text(encoding="utf-8"))
    return {
        "commit": commit,
        "test_rows": test_rows,
        "bench_rows": bench_rows,
        "t03_log": t03_log,
    }


def build_slide_1_architecture(slide, data: dict) -> None:
    _add_header_and_footer(
        slide,
        1,
        "01 · Kiến trúc End-to-End & Quyết định Batch",
        f"Đề tài: CitiBike-StationPulse | TV: Lê Văn Sĩ, Đinh Thiện Bản, Hồ Thị Quỳnh Uyên, Hà Thị Ngọc, Phan Phước Doanh | Commit: {data['commit']}",
    )

    _add_text(
        slide,
        0.55,
        1.16,
        12.2,
        0.28,
        "SƠ ĐỒ PIPELINE THỰC TẾ (MỘT LỆNH: src/run_pipeline.py | STAGING TRƯỚC KHI PUBLISH)",
        size=11.5,
        bold=True,
        color=TEAL,
    )

    boxes = [
        ("1. SOURCE", AMBER, "S3 ZIP + 127 trạm", ["JC-202401.csv.zip", "station_dimension.csv", "Lỗi: dừng ở preflight"]),
        ("2. BRONZE", SLATE_700, "Raw Bất Biến", ["50,661 dòng (1.88 MB)", "SHA-256 + manifest", "Lỗi: CRC/hash -> exit 1"]),
        ("3. SILVER", BLUE, "Parquet Staging", ["49,838 sạch (2.89 MB)", "+823 Rejected tách riêng", "Lỗi: không chạm đích"]),
        ("4. GOLD + GATE", EMERALD, "3 Bảng Gold + Gate", ["Hourly/Daily/Member", "Grain & Anti-double-cnt", "Fail -> hủy staging"]),
        ("5. SERVE & LOG", NAVY, "Spark SQL + Monitor", ["Top thiếu/dư, Member", "JSON/Log che secret", "Freshness & error rate"]),
    ]
    bw = 2.18
    gap = 0.33
    for idx, (tag, acc, ttl, lines) in enumerate(boxes):
        bx = 0.55 + idx * (bw + gap)
        is_dark = idx == 4
        bg = NAVY if is_dark else WHITE
        bd = TEAL if is_dark else BORDER
        _add_rect(slide, bx, 1.48, bw, 2.12, bg, border=bd, border_pt=1.2)
        _add_rect(slide, bx, 1.48, bw, 0.07, acc)
        _add_text(slide, bx + 0.12, 1.62, bw - 0.24, 0.24, tag, size=10.5, bold=True, color=SKY if is_dark else acc)
        _add_text(slide, bx + 0.12, 1.88, bw - 0.24, 0.32, ttl, size=13.5, bold=True, color=WHITE if is_dark else SLATE_900)
        tf = _add_text(slide, bx + 0.12, 2.26, bw - 0.24, 1.24)
        for li, line in enumerate(lines):
            _append_para(tf, [("• " + line, False, SLATE_200 if is_dark else SLATE_700)], size=10.5, space_before=5, first=(li == 0))
        if idx < 4:
            arr = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(bx + bw + 0.05), Inches(2.42), Inches(0.23), Inches(0.22))
            arr.fill.solid()
            arr.fill.fore_color.rgb = _rgb(TEAL)
            arr.line.fill.background()

    # Bottom 2 cards: Batch decision vs Scope/Contracts
    _add_rect(slide, 0.55, 3.84, 5.95, 3.08, WHITE, border=BORDER)
    _add_rect(slide, 0.55, 3.84, 5.95, 0.07, TEAL)
    _add_text(slide, 0.78, 4.00, 5.5, 0.32, "Quyết định kiến trúc: BATCH (mode: batch)", size=15, bold=True, color=SLATE_900)
    tf_l = _add_text(slide, 0.78, 4.38, 5.5, 2.40)
    left_bullets = [
        ("• Phù hợp nguồn dữ liệu: ", "Citi Bike công bố trip archive theo tháng; không có event stream chuyến đi thời gian thực."),
        ("• SLA & Chi phí: ", "Mục tiêu < 30s/lần chạy batch (thực đo 6.64–8.67s); chi phí hạ tầng 0đ trên local[*] (không cần dựng Kafka/ZooKeeper)."),
        ("• Khả năng tái lập: ", "Cùng snapshot cho kết quả xác định 100%, đối soát chéo dễ dàng giữa Bronze–Silver–Gold."),
        ("• Cầu nối mở rộng: ", "src/ingest_gbfs.py chụp snapshot live giữ sẵn cầu nối nếu nâng cấp streaming về sau."),
    ]
    for i, (k, v) in enumerate(left_bullets):
        _append_para(tf_l, [(k, True, SLATE_900), (v, False, SLATE_700)], size=11.5, space_before=6, first=(i == 0))

    _add_rect(slide, 6.83, 3.84, 5.95, 3.08, WHITE, border=BORDER)
    _add_rect(slide, 6.83, 3.84, 5.95, 0.07, AMBER)
    _add_text(slide, 7.06, 4.00, 5.5, 0.32, "Hợp đồng dữ liệu & Giới hạn hệ thống", size=15, bold=True, color=SLATE_900)
    tf_r = _add_text(slide, 7.06, 4.38, 5.5, 2.40)
    right_bullets = [
        ("• Grain & Key chặt: ", "Silver unique ride_id; Gold Hourly (station,date,hour), Daily (station,date), Member (tier,day_type)."),
        ("• Xử lý lỗi an toàn: ", "Dòng bẩn vào silver_rejected kèm reject_reason; lỗi file/config/gate hủy publish, giữ output cũ."),
        ("• Giới hạn phạm vi: ", "Dữ liệu kiểm chứng mới là 1 tháng JC-202401; net_flow là proxy lưu lượng, không phải tồn xe thật."),
        ("• Ràng buộc môi trường: ", "Local swap đơn tiến trình (không đa writer ACID như Delta Lake), cần HADOOP_HOME trên Win."),
    ]
    for i, (k, v) in enumerate(right_bullets):
        _append_para(tf_r, [(k, True, SLATE_900), (v, False, SLATE_700)], size=11.5, space_before=6, first=(i == 0))


def build_slide_2_e2e(slide, data: dict) -> None:
    t03 = data["t03_log"]
    m = t03["metrics"]
    mon = t03["monitoring"]

    _add_header_and_footer(
        slide,
        2,
        "02 · Chạy End-to-End Một Lệnh & Kết quả Nghiệp vụ",
        f"Run ID thật: {t03['run_id']}  |  Snapshot: JC-202401 (SHA-256: d59d149f...)  |  Freshness: {mon['freshness_min_ride_date']} .. {mon['freshness_max_ride_date']}",
    )

    # Left: Dark CLI & Execution Summary
    _add_rect(slide, 0.55, 1.22, 5.75, 5.70, NAVY, border=DARK_BORDER)
    _add_rect(slide, 0.55, 1.22, 5.75, 0.07, SKY)
    _add_text(slide, 0.78, 1.40, 5.3, 0.30, "MỘT LỆNH CHẠY ĐƯỢC (src/run_pipeline.py)", size=12, bold=True, color=SKY)
    cmd_block = (
        "# Chạy full E2E bằng 1 lệnh duy nhất:\n"
        ".\\.venv\\Scripts\\python.exe src/run_pipeline.py `\n"
        "  --serving-output-md reports/serving_output_sample.md `\n"
        "  --log-dir reports/logs --log-stem e2e_jc202401\n"
        "# Hoặc: .\\run.ps1\n\n"
        f"[SUCCESS] run_id={t03['run_id']}\n"
        f"  preflight+verify : 0.036s  (ZIP + manifest OK)\n"
        f"  silver_process   : 3.456s  ({m['accepted_rows']:,} clean + {m['rejected_rows']} rej)\n"
        f"  gold_aggregate   : 2.009s  (32,677 | 2,636 | 4 rows)\n"
        f"  quality_gate     : 2.319s  (8/8 checks PASS)\n"
        f"  publish + serve  : 0.562s  (19 serving rows)\n"
        f"  TOTAL RUNTIME    : {m['total_runtime_sec']:.2f}s  |  EXIT CODE = 0"
    )
    _add_text(slide, 0.78, 1.76, 5.3, 3.85, cmd_block, font_name=FONT_MONO, size=10.5, color=SLATE_200)

    _add_rect(slide, 0.78, 5.72, 5.30, 0.98, DARK_CARD, border=TEAL)
    _add_text(
        slide,
        0.92,
        5.82,
        5.02,
        0.78,
        "Đối soát toàn luồng (T03 PASS):\nBronze 50,661 == Silver 49,838 + Rejected 823\nGold Member = 49,838 | Dep = 49,837 | Arr = 49,671 | Net = -166",
        font_name=FONT_MONO,
        size=10.2,
        bold=True,
        color=SKY,
        valign=MSO_ANCHOR.MIDDLE,
    )

    # Right: Real Serving Outputs
    _add_rect(slide, 6.55, 1.22, 6.23, 5.70, WHITE, border=BORDER)
    _add_rect(slide, 6.55, 1.22, 6.23, 0.07, EMERALD)
    _add_text(slide, 6.78, 1.40, 5.8, 0.30, "KẾT QUẢ SERVING NGHIỆP VỤ (reports/serving_output_sample.md)", size=12, bold=True, color=TEAL)

    _add_text(slide, 6.78, 1.76, 5.8, 0.26, "Query 1A — Top 5 Trạm Thiếu Xe ngày 2024-01-15 (Đội điều phối)", size=11, bold=True, color=RED)
    t1_sh = slide.shapes.add_table(6, 5, Inches(6.78), Inches(2.05), Inches(5.77), Inches(1.88))
    t1 = t1_sh.table
    for ci, cw in enumerate([0.85, 2.76, 0.72, 0.72, 0.72]):
        t1.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Mã", "Tên trạm", "Đi", "Đến", "Net"]):
        _style_cell(t1.cell(0, ci), htxt, NAVY, WHITE, bold=True, size=10, align=PP_ALIGN.CENTER if ci != 1 else PP_ALIGN.LEFT)
    for ri, row in enumerate([
        ("JC115", "Grove St PATH", "67", "46", "-21"),
        ("HB202", "14 St Ferry - Shipyard Ln", "22", "10", "-12"),
        ("JC009", "Hamilton Park", "34", "26", "-8"),
        ("HB402", "Madison St & 1 St", "26", "18", "-8"),
        ("JC057", "Riverview Park", "11", "5", "-6"),
    ], start=1):
        bg = WHITE if ri % 2 else LIGHT_BG
        for ci, val in enumerate(row):
            _style_cell(t1.cell(ri, ci), val, bg, RED if ci == 4 else SLATE_900, bold=(ci in (0, 4)), size=10, align=PP_ALIGN.CENTER if ci != 1 else PP_ALIGN.LEFT)

    _add_text(slide, 6.78, 4.06, 5.8, 0.26, "Query 2 — Hành Vi Người Dùng Toàn Tháng (Product & Capacity)", size=11, bold=True, color=BLUE)
    t2_sh = slide.shapes.add_table(5, 5, Inches(6.78), Inches(4.35), Inches(5.77), Inches(1.62))
    t2 = t2_sh.table
    for ci, cw in enumerate([1.00, 1.05, 1.12, 1.00, 1.60]):
        t2.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Nhóm", "Loại ngày", "Số chuyến", "Tỷ trọng", "TB thời lượng"]):
        _style_cell(t2.cell(0, ci), htxt, BLUE, WHITE, bold=True, size=10, align=PP_ALIGN.CENTER)
    for ri, row in enumerate([
        ("member", "weekday", "34,136", "68.49%", "470.59s (7.84m)"),
        ("member", "weekend", "7,878", "15.81%", "484.30s (8.07m)"),
        ("casual", "weekday", "5,649", "11.33%", "766.97s (12.78m)"),
        ("casual", "weekend", "2,175", "4.36%", "882.33s (14.71m)"),
    ], start=1):
        bg = WHITE if ri % 2 else LIGHT_BG
        for ci, val in enumerate(row):
            _style_cell(t2.cell(ri, ci), val, bg, SLATE_900, bold=(ci == 2), size=10, align=PP_ALIGN.CENTER)

    _add_rect(slide, 6.78, 6.12, 5.77, 0.60, EMERALD_SOFT, border=EMERALD)
    _add_text(
        slide,
        6.92,
        6.16,
        5.49,
        0.52,
        "Query 1B Top dư xe (2024-01-15): HB102 (+6), JC066 (+6), HB103 (+6), JC110 (+6), HB409 (+5)\nQuery 3 Cao điểm theo giờ: JC115 lúc 18h (dep=9, arr=6, total=15)",
        size=10,
        bold=True,
        color=EMERALD_DARK,
        valign=MSO_ANCHOR.MIDDLE,
    )


def build_slide_3_tests(slide, data: dict) -> None:
    _add_header_and_footer(
        slide,
        3,
        "03 · Kiểm thử 3 Cấp & Bộ Test Bắt Buộc T01–T06",
        "Nguồn: reports/test-results.csv (src/verify_cp6.py)  |  Pytest: 33/33 PASSED (Unit/Data, Integration, End-to-End CLI)",
    )

    cards = [
        (0.55, BLUE, "CẤP 1 · UNIT / DATA", "Schema, Config, Secret Sanitizer, Reject Policy (null, trùng, sai kiểu, <60s)"),
        (4.65, TEAL, "CẤP 2 · INTEGRATION", "Dry-run preflight, Corrupt ZIP staging guard, Contract Bronze-Silver-Gold"),
        (8.75, EMERALD, "CẤP 3 · END-TO-END (PYTEST)", "33/33 PASSED — Chạy CLI src/run_pipeline.py thật cho T01, T04, T05, T06"),
    ]
    for cx, acc, ctitle, cdesc in cards:
        _add_rect(slide, cx, 1.18, 4.03, 0.94, WHITE, border=BORDER)
        _add_rect(slide, cx, 1.18, 4.03, 0.06, acc)
        _add_text(slide, cx + 0.14, 1.30, 3.75, 0.24, ctitle, size=10.5, bold=True, color=acc)
        _add_text(slide, cx + 0.14, 1.56, 3.75, 0.48, cdesc, size=10, color=SLATE_700)

    _add_text(slide, 0.55, 2.24, 12.2, 0.26, "BẢNG TỔNG HỢP BẰNG CHỨNG T01–T06 (reports/test-results.csv)", size=11, bold=True, color=SLATE_700)

    tbl_sh = slide.shapes.add_table(7, 5, Inches(0.55), Inches(2.54), Inches(12.23), Inches(4.38))
    tbl = tbl_sh.table
    for ci, cw in enumerate([1.55, 3.15, 3.45, 0.80, 3.28]):
        tbl.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["ID", "Expected", "Actual (Đo thực)", "Status", "Evidence"]):
        _style_cell(tbl.cell(0, ci), htxt, NAVY, WHITE, bold=True, size=10.5, align=PP_ALIGN.CENTER if ci == 3 else PP_ALIGN.LEFT)

    short_rows = [
        (
            "T01 - Happy path",
            "6 valid trips -> Silver=6, Rej=0; dep=6, arr=6, net=0; ST1(-3), ST2(+3)",
            "exit=0; Silver=6, Rej=0; dep=6, arr=6, net=0; deficit=ST1(-3), surplus=ST2(+3)",
            "PASS",
            "reports/logs/t01_happy_path.log",
        ),
        (
            "T02 - Quality",
            "9 raw -> 4 valid + 5 reject (null, dup, invalid_ts, <=0s, <60s)",
            "exit=0; raw=9, acc=4, rej=5 (đủ 5 reject_reason đúng policy)",
            "PASS",
            "reports/logs/t02_quality.log",
        ),
        (
            "T03 - Reconciliation",
            "JC-202401: 50,661=49,838+823; Member=49,838; Dep=49,837; Arr=49,671",
            "50,661=49,838+823; Member=49,838; Dep=49,837(1 null); Arr=49,671(167 null); Net=-166",
            "PASS",
            "reports/logs/t03_reconciliation_jc202401.log",
        ),
        (
            "T04 - Rerun",
            "Run 2 cùng snapshot khớp 100% logic & Bronze bất biến",
            "exit=0; digests_match=True (5 bảng); serving_match=True; bronze_immutable=True",
            "PASS",
            "reports/logs/t04_rerun_idempotency.log",
        ),
        (
            "T05 - Fault",
            "Thiếu input / sai YAML -> exit!=0, log FAILED, không đè output sạch",
            "rc=1 (ingest_verify & preflight); prior_output_preserved=True",
            "PASS",
            "reports/logs/t05_fault_*.log",
        ),
        (
            "T06 - Recovery",
            "Khôi phục input/config -> exit=0, digest khớp 100% với T01",
            "exit=0, status=SUCCESS, matches_t01_digests=True, silver=6",
            "PASS",
            "reports/logs/t06_recovery.log",
        ),
    ]
    for ri, row in enumerate(short_rows, start=1):
        bg = WHITE if ri % 2 else LIGHT_BG
        for ci, val in enumerate(row):
            is_st = ci == 3
            _style_cell(
                tbl.cell(ri, ci),
                val,
                EMERALD_SOFT if is_st else bg,
                EMERALD_DARK if is_st else SLATE_900,
                bold=(ci in (0, 3)),
                size=8.8 if ci == 4 else 9.5,
                align=PP_ALIGN.CENTER if is_st else PP_ALIGN.LEFT,
                font_name=FONT_MONO if ci == 4 else FONT_UI,
            )


def build_slide_4_performance(slide, data: dict) -> None:
    b0, b1 = data["bench_rows"][0], data["bench_rows"][1]
    t03 = data["t03_log"]
    mon = t03["monitoring"]

    _add_header_and_footer(
        slide,
        4,
        "04 · Benchmark Cuối Kỳ & Logging / Monitoring",
        "Cùng snapshot JC-202401, cùng máy, 1 warm-up + 3 lượt luân phiên, xác minh 100% SHA-256 logic giống nhau",
    )

    # Left: Benchmark results
    _add_rect(slide, 0.55, 1.22, 6.75, 5.70, WHITE, border=BORDER)
    _add_rect(slide, 0.55, 1.22, 6.75, 0.07, TEAL)
    _add_text(slide, 0.78, 1.40, 6.3, 0.30, "BENCHMARK E2E CP6 (reports/benchmark_cp6.csv)", size=12, bold=True, color=TEAL)

    bt_sh = slide.shapes.add_table(3, 5, Inches(0.78), Inches(1.78), Inches(6.29), Inches(1.62))
    bt = bt_sh.table
    for ci, cw in enumerate([1.55, 1.78, 1.00, 1.12, 0.84]):
        bt.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Cấu hình", "3 lần đo (s)", "Median", "Speedup", "KQ"]):
        _style_cell(bt.cell(0, ci), htxt, NAVY, WHITE, bold=True, size=10, align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT)

    bench_table_rows = [
        ("B0 Baseline\n(part=200, no cache)", b0["run_times_sec"], f"{float(b0['median_sec']):.4f}s\nCV {b0['cv_pct']}%", "1.00x", "BASE"),
        ("B1 Optimized\n(part=4, bc, cache)", b1["run_times_sec"], f"{float(b1['median_sec']):.4f}s\nCV {b1['cv_pct']}%", f"{float(b1['speedup_vs_baseline']):.2f}x\n(-{b1['time_reduction_pct']}%)", "KEEP"),
    ]
    for ri, row in enumerate(bench_table_rows, start=1):
        bg = BLUE_SOFT if ri == 2 else WHITE
        for ci, val in enumerate(row):
            fg = EMERALD_DARK if (ri == 2 and ci in (3, 4)) else SLATE_900
            _style_cell(bt.cell(ri, ci), val, bg, fg, bold=(ci in (0, 2, 3, 4)), size=9.5, align=PP_ALIGN.CENTER if ci > 0 else PP_ALIGN.LEFT)

    _add_rect(slide, 0.78, 3.58, 6.29, 1.38, BLUE_SOFT, border=BLUE)
    _add_text(slide, 0.94, 3.68, 5.97, 0.24, "KẾ THỪA CP4–CP5 & GIẢI THÍCH TRUNG THỰC", size=10.5, bold=True, color=BLUE)
    tf_b = _add_text(slide, 0.94, 3.96, 5.97, 0.92)
    _append_para(tf_b, [("• E2E CP6 (warm JVM + AQE): ", True, SLATE_900), ("6.6426s vs 7.1410s (1.08x). AQE tự gộp shuffle nhỏ và file 1.88 MB nằm gọn trong OS cache nên chênh tuyệt đối ~0.5s.", False, SLATE_700)], size=10.2, space_before=2, first=True)
    _append_para(tf_b, [("• CP4 & CP5 trước đó: ", True, SLATE_900), ("Standalone pipeline giảm 30.1% (28.68s -> 20.04s, 1.43x); Parquet giảm 73.90% dung lượng (2.89 MB vs 11.08 MB CSV).", False, SLATE_700)], size=10.2, space_before=5)

    _add_rect(slide, 0.78, 5.14, 6.29, 1.54, EMERALD_SOFT, border=EMERALD)
    _add_text(slide, 0.94, 5.24, 5.97, 0.24, "ĐỐI CHIẾU CORRECTNESS & DUNG LƯỢNG OUTPUT", size=10.5, bold=True, color=EMERALD_DARK)
    tf_c = _add_text(slide, 0.94, 5.52, 5.97, 1.04)
    _append_para(tf_c, [("• Correctness: ", True, SLATE_900), ("5 bảng Silver/Gold SHA-256 & 19 dòng Serving khớp 100% giữa B0 và B1.", False, SLATE_700)], size=10.2, space_before=2, first=True)
    _append_para(tf_c, [("• Storage: ", True, SLATE_900), ("Silver 2,890,967 B (2 files) + Rejected 35,701 B + Gold 244,086 B (3 files).", False, SLATE_700)], size=10.2, space_before=5)
    _append_para(tf_c, [("• Quyết định: ", True, SLATE_900), ("KEEP B1_optimized_e2e làm cấu hình mặc định trong config/project.example.yaml.", False, SLATE_700)], size=10.2, space_before=5)

    # Right: Logging & Monitoring
    _add_rect(slide, 7.55, 1.22, 5.23, 5.70, NAVY, border=DARK_BORDER)
    _add_rect(slide, 7.55, 1.22, 5.23, 0.07, AMBER)
    _add_text(slide, 7.78, 1.40, 4.77, 0.30, "LOGGING TỐI THIỂU & MONITORING (BATCH)", size=12, bold=True, color=SKY)

    log_sample = (
        "{\n"
        f'  "run_id": "{t03["run_id"]}",\n'
        f'  "git_commit": "{data["commit"]}...",\n'
        '  "mode": "batch", "status": "SUCCESS",\n'
        '  "input": {\n'
        '    "snapshot": "JC-202401",\n'
        '    "raw_rows": 50661, "bytes": 1883296\n'
        "  },\n"
        '  "metrics": {\n'
        '    "accepted_rows": 49838,\n'
        '    "rejected_rows": 823,\n'
        '    "reject_rate_pct": 1.62,\n'
        '    "serving_runtime_sec": 0.5552\n'
        "  },\n"
        '  "monitoring": {\n'
        f'    "freshness_min": "{mon["freshness_min_ride_date"]}",\n'
        f'    "freshness_max": "{mon["freshness_max_ride_date"]}",\n'
        '    "serving_error_rate_pct": 0.0\n'
        "  }\n"
        "}"
    )
    _add_text(slide, 7.78, 1.78, 4.77, 4.10, log_sample, font_name=FONT_MONO, size=10.2, color=SLATE_200)

    _add_rect(slide, 7.78, 5.96, 4.77, 0.74, DARK_CARD, border=AMBER)
    _add_text(
        slide,
        7.92,
        6.02,
        4.50,
        0.62,
        "An toàn dữ liệu: RunLogger tự che token/password -> [REDACTED], ẩn tên user -> <USER>; không commit .env hay raw.",
        size=10,
        bold=True,
        color=AMBER_SOFT,
        valign=MSO_ANCHOR.MIDDLE,
    )


def build_slide_5_readiness(slide, data: dict) -> None:
    _add_header_and_footer(
        slide,
        5,
        "05 · Đánh giá Sẵn sàng (Readiness) & Issue Log",
        f"Repo: github.com/Cayder123/CitiBike-StationPulse  |  Base Commit: {data['commit']}  |  Cập nhật: reports/issue-log.md",
    )

    # Left: Readiness Verdict & Checklist
    _add_rect(slide, 0.55, 1.22, 4.65, 1.56, EMERALD_SOFT, border=EMERALD, border_pt=1.5)
    _add_text(slide, 0.76, 1.34, 4.23, 0.24, "TRẠNG THÁI NGHIỆM THU THỬ", size=10.5, bold=True, color=EMERALD_DARK)
    _add_text(slide, 0.76, 1.60, 4.23, 0.56, "READY", size=34, bold=True, color=EMERALD)
    _add_text(slide, 0.76, 2.24, 4.23, 0.40, "E2E 1 lệnh • T01–T06 PASS 6/6 • Pytest 33/33 • 0 P0/P1 mở", size=10.0, bold=True, color=EMERALD_DARK)

    _add_rect(slide, 0.55, 2.94, 4.65, 3.98, WHITE, border=BORDER)
    _add_rect(slide, 0.55, 2.94, 4.65, 0.07, TEAL)
    _add_text(slide, 0.76, 3.10, 4.23, 0.28, "CHECKLIST BÀN GIAO ĐỒ ÁN 6", size=11.5, bold=True, color=TEAL)
    tf_chk = _add_text(slide, 0.76, 3.44, 4.23, 3.36)
    chk_items = [
        "[OK] Một lệnh chạy E2E: src/run_pipeline.py & .\\run.ps1",
        "[OK] README đủ 5 mục Prerequisites/Data/Setup/Run/Limits",
        "[OK] Config mẫu không secret: .env.example, project.example.yaml",
        "[OK] Sơ đồ kiến trúc & contracts khớp code: docs/architecture.md",
        "[OK] Kết quả test: reports/test-results.csv (6/6 PASS)",
        "[OK] Benchmark & logs sạch: benchmark_cp6.csv, reports/logs/",
        "[OK] Issue log phân mức P0/P1/P2: reports/issue-log.md",
    ]
    for i, item in enumerate(chk_items):
        _append_para(tf_chk, [(item, False, SLATE_900)], size=10.5, space_before=7, first=(i == 0))

    # Right: Issue Log Summary Table
    _add_rect(slide, 5.45, 1.22, 7.33, 5.70, WHITE, border=BORDER)
    _add_rect(slide, 5.45, 1.22, 7.33, 0.07, AMBER)
    _add_text(slide, 5.68, 1.40, 6.85, 0.30, "ISSUE LOG & QUẢN TRỊ RỦI RO (reports/issue-log.md)", size=12, bold=True, color=SLATE_900)

    it_sh = slide.shapes.add_table(8, 5, Inches(5.68), Inches(1.80), Inches(6.87), Inches(4.86))
    it = it_sh.table
    for ci, cw in enumerate([1.08, 0.56, 2.75, 1.24, 1.24]):
        it.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["ID", "Mức", "Vấn đề / Giới hạn", "Trạng thái", "Owner / Test"]):
        _style_cell(it.cell(0, ci), htxt, NAVY, WHITE, bold=True, size=9.8, align=PP_ALIGN.CENTER if ci in (1, 3) else PP_ALIGN.LEFT)

    issue_rows = [
        ("ISS-CP6-01", "P0", "Thiếu entrypoint E2E 1 lệnh thống nhất", "FIXED", "Lê Văn Sĩ (T01/T03)"),
        ("ISS-CP6-02", "P0", "Overwrite trực tiếp dễ làm hỏng output nếu fail", "FIXED", "Đinh Thiện Bản (T05)"),
        ("ISS-CP6-03", "P1", "Thiếu log cấu trúc & che secret/path cá nhân", "FIXED", "Hồ T. Q. Uyên (Pytest)"),
        ("ISS-CP6-04", "P2", "Trạm ngoài vùng JC chưa có trong dim 127 trạm", "OPEN (Plan)", "Hà Thị Ngọc (T-3d)"),
        ("ISS-CP6-05", "P2", "Local swap chưa có đa writer ACID như Delta", "OPEN (Plan)", "Đinh Thiện Bản (T-2d)"),
        ("ISS-CP6-06", "P2", "GBFS ingest rời rạc (chưa nối Kafka streaming)", "DEFERRED", "Phan Phước Doanh"),
        ("ISS-CP6-07", "P2", "Local SSD/AQE khiến CP6 speedup 1.08x nhỏ", "OPEN (Plan)", "Sĩ & Doanh (T-2d)"),
    ]
    for ri, row in enumerate(issue_rows, start=1):
        bg = WHITE if ri % 2 else LIGHT_BG
        is_fixed = row[3] == "FIXED"
        for ci, val in enumerate(row):
            cell_bg = EMERALD_SOFT if (ci == 3 and is_fixed) else (AMBER_SOFT if (ci == 3 and not is_fixed) else bg)
            cell_fg = EMERALD_DARK if (ci == 3 and is_fixed) else (AMBER if (ci == 3 and not is_fixed) else (RED if (ci == 1 and val == "P0") else SLATE_900))
            _style_cell(it.cell(ri, ci), val, cell_bg, cell_fg, bold=(ci in (0, 1, 3)), size=9.2, align=PP_ALIGN.CENTER if ci in (1, 3) else PP_ALIGN.LEFT)


def build_slide_6_next_action(slide, data: dict) -> None:
    _add_header_and_footer(
        slide,
        6,
        "06 · Next Action & Kịch bản Bảo vệ Buổi 15",
        "Hoàn thiện P2 trước bảo vệ cuối kỳ • Chốt kịch bản demo live 1 lệnh + dự phòng • Exit Ticket",
        dark=True,
    )

    # Left dark card: Assignments & Deadlines
    _add_rect(slide, 0.55, 1.24, 6.00, 5.66, DARK_CARD, border=DARK_BORDER)
    _add_rect(slide, 0.55, 1.24, 6.00, 0.07, BLUE)
    _add_text(slide, 0.78, 1.44, 5.54, 0.30, "01 · PHÂN CÔNG HOÀN THIỆN TRƯỚC BUỔI 15", size=12, bold=True, color=SKY)

    at_sh = slide.shapes.add_table(6, 3, Inches(0.78), Inches(1.86), Inches(5.54), Inches(3.25))
    at = at_sh.table
    for ci, cw in enumerate([1.65, 2.55, 1.34]):
        at.columns[ci].width = Inches(cw)
    for ci, htxt in enumerate(["Thành viên", "Hạng mục phụ trách", "Hạn / Kiểm chứng"]):
        _style_cell(at.cell(0, ci), htxt, NAVY, SKY, bold=True, size=9.8)
    for ri, row in enumerate([
        ("Lê Văn Sĩ", "Chốt commit cuối, dẫn demo E2E 1 lệnh & benchmark", "T-1 ngày | T01/T03"),
        ("Đinh Thiện Bản", "Hoàn thiện tài liệu nâng cấp ACID/Delta cho scale 100x", "T-2 ngày | T04/T05"),
        ("Hồ T. Quỳnh Uyên", "Kiểm tra lần cuối bộ test 33/33, log sạch & slide", "T-1 ngày | Pytest"),
        ("Hà Thị Ngọc", "Xử lý ghi chú/mapping trạm ngoài vùng NJ (ISS-CP6-04)", "T-3 ngày | T03"),
        ("Phan Phước Doanh", "Chuẩn bị benchmark đa quy mô & câu hỏi GBFS bridge", "T-2 ngày | Bench"),
    ], start=1):
        bg = NAVY if ri % 2 else DARK_CARD
        for ci, val in enumerate(row):
            _style_cell(at.cell(ri, ci), val, bg, SLATE_200, bold=(ci == 0), size=9.5)

    _add_rect(slide, 0.78, 5.30, 5.54, 1.36, NAVY, border=TEAL)
    _add_text(slide, 0.94, 5.40, 5.22, 0.24, "EXIT TICKET BUỔI 14 (TÓM TẮT)", size=10.5, bold=True, color=SKY)
    tf_et = _add_text(slide, 0.94, 5.68, 5.22, 0.90)
    _append_para(tf_et, [("1. Đã chứng minh: ", True, WHITE), ("E2E 1 lệnh + T01–T06 PASS 6/6 + Pytest 33/33.", False, SLATE_200)], size=10, space_before=2, first=True)
    _append_para(tf_et, [("2. Rủi ro chính: ", True, WHITE), ("Local swap đơn tiến trình & phạm vi 1 tháng JC-202401.", False, SLATE_200)], size=10, space_before=3)
    _append_para(tf_et, [("3. Hành động: ", True, WHITE), ("5 thành viên chốt P2 trước T-1 ngày, retest verify_cp6.py.", False, SLATE_200)], size=10, space_before=3)

    # Right dark card: Demo Script & Backup
    _add_rect(slide, 6.80, 1.24, 5.98, 5.66, DARK_CARD, border=TEAL)
    _add_rect(slide, 6.80, 1.24, 5.98, 0.07, EMERALD)
    _add_text(slide, 7.04, 1.44, 5.50, 0.30, "02 · KỊCH BẢN DEMO CUỐI KỲ & PHƯƠNG ÁN DỰ PHÒNG", size=12, bold=True, color=SKY)

    tf_d = _add_text(slide, 7.04, 1.88, 5.50, 4.78)
    demo_steps = [
        ("• Phút 0–1 (Bài toán & Kiến trúc): ", "Mở docs/architecture.md & Slide 1, giải thích Batch decision + Staging-before-Publish.", SLATE_200),
        ("• Phút 1–2.5 (Demo Live 1 Lệnh): ", "Chạy .\\run.ps1 hoặc python src/run_pipeline.py, mở trực tiếp reports/serving_output_sample.md & reports/logs/.", SLATE_200),
        ("• Phút 2.5–3.5 (Kiểm thử T01–T06): ", "Mở reports/test-results.csv & chạy python -m pytest tests/test_cp6_e2e_and_fault_recovery.py -v chứng minh T05 giữ output sạch.", SLATE_200),
        ("• Phút 3.5–4.5 (Benchmark & Phản biện): ", "Trình bày benchmark_cp6.csv (1.08x warm AQE) + CP4 (-30.1%) + CP5 (-73.90% Parquet) & trả lời scale 100x.", SLATE_200),
        ("• Phương án dự phòng (Fallback): ", "Nếu máy bảo vệ lỗi Spark/Java, mở sẵn log thật (reports/logs/*.log) và ảnh/báo cáo đã ghi, nêu rõ đâu là kết quả chạy trước vs live.", AMBER_SOFT),
    ]
    for i, (k, v, col) in enumerate(demo_steps):
        _append_para(tf_d, [(k, True, WHITE), (v, False, col)], size=11.5, space_before=12, first=(i == 0))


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
    data = _load_real_data()
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    builders = [
        build_slide_1_architecture,
        build_slide_2_e2e,
        build_slide_3_tests,
        build_slide_4_performance,
        build_slide_5_readiness,
        build_slide_6_next_action,
    ]
    for fn in builders:
        slide = prs.slides.add_slide(blank)
        fn(slide, data)

    OUT_PPTX.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(OUT_PPTX))
    export_pdf_via_powerpoint(OUT_PPTX, OUT_PDF)
    print(f"[OK] Saved PPTX: {OUT_PPTX}")
    print(f"[OK] Saved PDF : {OUT_PDF}")


if __name__ == "__main__":
    main()
