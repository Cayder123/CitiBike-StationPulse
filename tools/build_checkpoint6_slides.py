"""Build the 6-slide Checkpoint 6 presentation matching the official template with locked backgrounds & real evidence captures."""

from __future__ import annotations

import csv
import json
import subprocess
import sys
from pathlib import Path

from lxml import etree
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.oxml import parse_xml
from pptx.oxml.ns import nsdecls, qn
from pptx.util import Inches, Pt

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.common.manifest import get_git_commit_hash

ASSETS_DIR = PROJECT_ROOT / "reports" / "slide_assets_cp6"
OUT_PPTX = PROJECT_ROOT / "reports" / "checkpoint6.pptx"
OUT_PDF = PROJECT_ROOT / "reports" / "checkpoint6.pdf"

E2E_JSON = PROJECT_ROOT / "reports" / "logs" / "e2e_jc202401.json"
TEST_CSV = PROJECT_ROOT / "reports" / "test-results.csv"
BENCH_CP6_CSV = PROJECT_ROOT / "reports" / "benchmark_cp6.csv"

FONT_UI = "Segoe UI"
FONT_MONO = "Consolas"

TEAL = "087E82"
NAVY = "102B46"
MUTED = "52677B"
TEXT = "24374B"
GREEN = "0E7A4B"
AMBER = "B76E00"


def _rgb(hex_str: str) -> RGBColor:
    h = hex_str.lstrip("#")
    return RGBColor(int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16))


def _set_locked_picture_background(slide, img_path: Path) -> None:
    """Embed a rasterized slide backdrop natively in <p:bg><p:bgPr><a:blipFill> so it is locked in PowerPoint."""
    _, r_id = slide.part.get_or_add_image_part(str(img_path))
    c_sld = slide._element.cSld

    existing_bg = c_sld.find(qn("p:bg"))
    if existing_bg is not None:
        c_sld.remove(existing_bg)

    bg_xml = (
        f'<p:bg {nsdecls("p", "a", "r")}>'
        f"  <p:bgPr>"
        f'    <a:blipFill rotWithShape="1">'
        f'      <a:blip r:embed="{r_id}"/>'
        f"      <a:stretch><a:fillRect/></a:stretch>"
        f"    </a:blipFill>"
        f"    <a:effectLst/>"
        f"  </p:bgPr>"
        f"</p:bg>"
    )
    bg_el = parse_xml(bg_xml)
    c_sld.insert(0, bg_el)


def _lock_shape_position(shape, is_picture: bool = False) -> None:
    """Add OpenXML shape/picture locks so embedded evidence & layout boxes cannot be moved accidentally."""
    sp = shape._element
    if is_picture:
        nv = sp.find(qn("p:nvPicPr"))
        c_nv = nv.find(qn("p:cNvPicPr")) if nv is not None else None
        if c_nv is not None:
            old = c_nv.find(qn("a:picLocks"))
            if old is not None:
                c_nv.remove(old)
            locks = etree.SubElement(c_nv, qn("a:picLocks"))
            locks.set("noChangeAspect", "1")
            locks.set("noMove", "1")
            locks.set("noResize", "1")
            locks.set("noRot", "1")
    else:
        nv = sp.find(qn("p:nvSpPr"))
        c_nv = nv.find(qn("p:cNvSpPr")) if nv is not None else None
        if c_nv is not None:
            old = c_nv.find(qn("a:spLocks"))
            if old is not None:
                c_nv.remove(old)
            locks = etree.SubElement(c_nv, qn("a:spLocks"))
            locks.set("noMove", "1")
            locks.set("noResize", "1")
            locks.set("noRot", "1")


def _add_textbox(
    slide,
    x: float,
    y: float,
    w: float,
    h: float,
    text: str = "",
    size: float = 10.5,
    bold: bool = False,
    color: str = TEXT,
    font_name: str = FONT_UI,
    align: PP_ALIGN = PP_ALIGN.LEFT,
    valign: MSO_ANCHOR = MSO_ANCHOR.TOP,
    lock: bool = True,
):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = valign
    tf.margin_left = Inches(0.03)
    tf.margin_right = Inches(0.03)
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
    if lock:
        _lock_shape_position(tb, is_picture=False)
    return tf


def _append_segments(
    tf,
    segments: list[tuple[str, bool, str]],
    size: float = 10.0,
    font_name: str = FONT_UI,
    space_before: float = 2.0,
    first: bool = False,
) -> None:
    p = tf.paragraphs[0] if first else tf.add_paragraph()
    p.space_before = Pt(0 if first else space_before)
    p.space_after = Pt(1.0)
    for txt, is_bold, col in segments:
        r = p.add_run()
        r.text = txt
        r.font.name = font_name
        r.font.size = Pt(size)
        r.font.bold = is_bold
        r.font.color.rgb = _rgb(col)


def _populate_slide_frame(
    slide,
    slide_num: int,
    eyebrow: str,
    title: str,
    subtitle: str,
    rows: list[tuple[str, list[list[tuple[str, bool, str]]]]],
    evidence_png: Path,
) -> None:
    # 1. Native locked slide background (cards, header line, evidence banner, footer baked in)
    bg_png = ASSETS_DIR / f"bg_slide_0{slide_num}.png"
    _set_locked_picture_background(slide, bg_png)

    # 2. Header textboxes (position-locked)
    _add_textbox(slide, 0.55, 0.20, 7.5, 0.26, eyebrow, size=11.0, bold=True, color=TEAL)
    _add_textbox(
        slide,
        8.2,
        0.20,
        4.58,
        0.26,
        "NHÓM 11 · CITIBIKE STATIONPULSE",
        size=10.5,
        bold=True,
        color=TEAL,
        align=PP_ALIGN.RIGHT,
    )
    _add_textbox(slide, 0.55, 0.45, 12.23, 0.46, title, size=24.0, bold=True, color=NAVY)
    _add_textbox(slide, 0.55, 1.05, 12.23, 0.34, subtitle, size=11.0, bold=False, color=MUTED)

    # 3. Left structured rows aligned inside the locked background cards
    n_rows = len(rows)
    y0 = 1.46
    total_h = 5.42
    gap = 0.10 if n_rows == 5 else 0.12
    row_h = (total_h - (n_rows - 1) * gap) / n_rows

    body_size = 9.4 if n_rows == 5 else 10.0
    label_size = 11.5 if n_rows == 5 else 12.0

    for idx, (label, paragraphs) in enumerate(rows):
        ry = y0 + idx * (row_h + gap)
        _add_textbox(
            slide,
            0.70,
            ry + 0.08,
            1.52,
            row_h - 0.16,
            label,
            size=label_size,
            bold=True,
            color=TEAL,
            valign=MSO_ANCHOR.MIDDLE,
        )
        tf_val = _add_textbox(
            slide,
            2.26,
            ry + 0.06,
            4.68,
            row_h - 0.12,
            valign=MSO_ANCHOR.MIDDLE,
        )
        for p_idx, segs in enumerate(paragraphs):
            _append_segments(tf_val, segs, size=body_size, space_before=2.5, first=(p_idx == 0))

    # 4. Right captured evidence PNG (position & aspect locked)
    pic = slide.shapes.add_picture(
        str(evidence_png),
        Inches(7.34),
        Inches(1.86),
        width=Inches(5.32),
        height=Inches(4.92),
    )
    _lock_shape_position(pic, is_picture=True)


def _load_data() -> dict:
    commit = (get_git_commit_hash() or "2b22481")[:7]
    e2e = json.loads(E2E_JSON.read_text(encoding="utf-8"))
    with TEST_CSV.open("r", encoding="utf-8") as f:
        test_rows = list(csv.DictReader(f))
    with BENCH_CP6_CSV.open("r", encoding="utf-8") as f:
        bench6 = list(csv.DictReader(f))
    return {"commit": commit, "e2e": e2e, "test_rows": test_rows, "bench6": bench6}


def build_slides(prs: Presentation, data: dict) -> None:
    blank = prs.slide_layouts[6]
    commit = data["commit"]
    e2e = data["e2e"]
    m = e2e["metrics"]
    mon = e2e["monitoring"]
    b0, b1 = data["bench6"][0], data["bench6"][1]

    # ------------------------------------------------------------------
    # SLIDE 1: 01 / ARCHITECTURE
    # ------------------------------------------------------------------
    s1 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s1,
        slide_num=1,
        eyebrow="01 / ARCHITECTURE",
        title="Kiến trúc triển khai thực tế",
        subtitle=f"Đề tài: CitiBike-StationPulse  |  Nhóm 11: Lê Văn Sĩ, Đinh Thiện Bản, Hồ Thị Quỳnh Uyên, Hà Thị Ngọc, Phan Phước Doanh  |  Commit: {commit}",
        rows=[
            (
                "Nguồn → Ingest",
                [
                    [("Nguồn: ", True, NAVY), ("Citi Bike S3 archive JC-202401 (50,661 dòng, 1.88 MB) + station_dimension.csv (127 trạm).", False, TEXT)],
                    [("Ingest: ", True, NAVY), ("src/ingest_trips.py stream .tmp → atomic rename, ghi manifest.json (SHA-256 d59d149f...).", False, TEXT)],
                ],
            ),
            (
                "Process → Storage",
                [
                    [("Spark ETL: ", True, NAVY), ("src/run_pipeline.py (PySpark 3.5.10) ghi vào .staging_<run_id>/ trước khi publish.", False, TEXT)],
                    [("Medallion: ", True, NAVY), ("Bronze ZIP bất biến → Silver Parquet (49,838 sạch + 823 rejected) → Gold 3 bảng (32,677 | 2,636 | 4) + Gate 8/8.", False, TEXT)],
                ],
            ),
            (
                "Serving",
                [
                    [("Spark SQL: ", True, NAVY), ("src/serving_query.py đọc trực tiếp Gold Parquet trả 4 bảng KPI + serving_output_sample.md.", False, TEXT)],
                    [("Người dùng: ", True, NAVY), ("Đội điều phối xe (trạm thiếu/dư xe) & Nhóm Product/Capacity (Member vs Casual).", False, TEXT)],
                ],
            ),
            (
                "Lựa chọn",
                [
                    [("Batch (mode: batch): ", True, TEAL), ("Phù hợp archive tháng, tái lập 100%, SLA <30s (đạt 6.6–16.6s), 0đ hạ tầng local[*].", False, TEXT)],
                    [("Giới hạn: ", True, AMBER), ("Mới kiểm chứng 1 tháng JC-202401; net_flow là proxy (không phải tồn kho vật lý); local swap đơn tiến trình.", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_01.png",
    )

    # ------------------------------------------------------------------
    # SLIDE 2: 02 / DEMO
    # ------------------------------------------------------------------
    s2 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s2,
        slide_num=2,
        eyebrow="02 / DEMO",
        title="End-to-end: lệnh chạy và đầu ra",
        subtitle="Chạy trọn vẹn từ Bronze ZIP đến Spark SQL Serving bằng 1 lệnh duy nhất; kèm ảnh chụp terminal & query thật.",
        rows=[
            (
                "Run",
                [
                    [("Lệnh: ", True, NAVY), (".\\.venv\\Scripts\\python.exe src/run_pipeline.py --serving-output-md reports/serving_output_sample.md (hoặc .\\run.ps1).", False, TEXT)],
                    [("Config & ID: ", True, NAVY), (f"project.example.yaml (part=4, bc=true, cache=true) | run_id: {e2e['run_id']} ({m['total_runtime_sec']:.2f}s, exit=0).", False, TEXT)],
                ],
            ),
            (
                "Input",
                [
                    [("Snapshot: ", True, NAVY), ("JC-202401-citibike-tripdata.csv.zip — 50,661 dòng raw, 1,883,296 bytes, SHA-256 khớp manifest.", False, TEXT)],
                    [("Dimension: ", True, NAVY), ("data/dim_stations/station_dimension.csv (127 trạm unique, 0 null ID).", False, TEXT)],
                ],
            ),
            (
                "Output",
                [
                    [("Silver / Gold: ", True, NAVY), ("Silver 49,838 + Rejected 823 | Gold hourly 32,677, daily 2,636, member 4 (tổng 244 KB).", False, TEXT)],
                    [("Nghiệp vụ: ", True, GREEN), ("Ngày 2024-01-15: thiếu nhất JC115 (-21), dư nhất HB102 (+6); Member weekday 34,136 (68.49%).", False, TEXT)],
                ],
            ),
            (
                "Evidence",
                [
                    [("Run logs: ", True, NAVY), ("reports/logs/e2e_jc202401.log & .json (đã che secret & <USER>).", False, TEXT)],
                    [("Query & Data: ", True, NAVY), ("reports/serving_output_sample.md | data/silver/ | data/gold/.", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_02.png",
    )

    # ------------------------------------------------------------------
    # SLIDE 3: 03 / TESTING
    # ------------------------------------------------------------------
    s3 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s3,
        slide_num=3,
        eyebrow="03 / TESTING",
        title="Kết quả kiểm thử",
        subtitle="Kiểm thử 3 cấp (Unit/Data, Integration, End-to-End CLI: 33/33 Pytest PASSED) và 6 ca bắt buộc T01–T06 (PASS 6/6).",
        rows=[
            (
                "T01 / T02",
                [
                    [("T01 Happy path: ", True, GREEN), ("6 trip chuẩn → Silver=6, Rej=0; Gold dep=6, arr=6, net=0; ST1(-3), ST2(+3) → PASS.", False, TEXT)],
                    [("T02 Quality: ", True, GREEN), ("9 dòng lỗi hỗn hợp → 4 accepted + 5 rejected (đủ 5 reject_reason: null, dup, ts, <=0s, <60s) → PASS.", False, TEXT)],
                ],
            ),
            (
                "T03 / T04",
                [
                    [("T03 Reconciliation: ", True, GREEN), ("JC-202401: 50,661 = 49,838 + 823; Member=49,838; Dep=49,837; Arr=49,671; Net=-166; grain unique → PASS.", False, TEXT)],
                    [("T04 Rerun: ", True, GREEN), ("Run 2 trên cùng snapshot khớp 100% SHA-256 logic 5 bảng & 19 dòng Serving, Bronze bất biến → PASS.", False, TEXT)],
                ],
            ),
            (
                "T05 / T06",
                [
                    [("T05 Fault: ", True, GREEN), ("Sandbox thiếu input (rc=1, ingest_verify) & bad config (rc=1, preflight); output sạch T01 giữ nguyên → PASS.", False, TEXT)],
                    [("T06 Recovery: ", True, GREEN), ("Khôi phục input/config hợp lệ → exit=0, status=SUCCESS, digest khớp T01 100% → PASS.", False, TEXT)],
                ],
            ),
            (
                "Evidence",
                [
                    [("Bảng T01–T06: ", True, NAVY), ("reports/test-results.csv (đủ Expected, Actual, Status, Evidence tại commit 2b22481).", False, TEXT)],
                    [("Log & Pytest: ", True, NAVY), ("reports/logs/t01..t06_*.log | pytest tests -v (33/33 PASSED).", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_03.png",
    )

    # ------------------------------------------------------------------
    # SLIDE 4: 04 / PERFORMANCE
    # ------------------------------------------------------------------
    s4 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s4,
        slide_num=4,
        eyebrow="04 / PERFORMANCE",
        title="Benchmark và monitoring",
        subtitle="Đo thực tế trên cùng snapshot JC-202401, cùng máy, full E2E action (không bỏ qua bước) và log giám sát đã lọc thông tin nhạy cảm.",
        rows=[
            (
                "Điều kiện",
                [
                    [("Môi trường: ", True, NAVY), ("Windows 11, Python 3.12.10, JDK 21.0.13.1, PySpark 3.5.10 (local[*], AQE=true).", False, TEXT)],
                    [("Giao thức: ", True, NAVY), ("Snapshot JC-202401 (50,661 dòng); 1 warm-up loại trừ + 3 lượt đo luân phiên; kiểm tra SHA-256 trước/sau.", False, TEXT)],
                ],
            ),
            (
                "Baseline → Optimized",
                [
                    [("E2E CP6: ", True, NAVY), (f"B0 {b0['run_times_sec']} median {float(b0['median_sec']):.4f}s (CV {b0['cv_pct']}%) → B1 {b1['run_times_sec']} median {float(b1['median_sec']):.4f}s (CV {b1['cv_pct']}%).", False, TEXT)],
                    [("Kết luận: ", True, GREEN), (f"Speedup {b1['speedup_vs_baseline']}x (-{b1['time_reduction_pct']}%), Correctness PASS 100%, KEEP. (CP5 Parquet -73.90% bytes; CP4 -30.1%).", False, TEXT)],
                ],
            ),
            (
                "Monitoring",
                [
                    [("Batch KPI: ", True, NAVY), (f"Runtime={m['total_runtime_sec']:.2f}s (cold) / 6.64s (warm) | Reject rate={m['reject_rate_pct']}% (823/50,661).", False, TEXT)],
                    [("Serving & Freshness: ", True, NAVY), (f"Query latency={mon['serving_query_latency_sec']}s | Error={mon['serving_error_rate_pct']}% | Data {mon['freshness_min_ride_date']}..{mon['freshness_max_ride_date']}.", False, TEXT)],
                ],
            ),
            (
                "Evidence",
                [
                    [("Benchmark CSV: ", True, NAVY), ("reports/benchmark_cp6.csv | reports/benchmark_cp5.csv | reports/logs/benchmark_cp6.log.", False, TEXT)],
                    [("Log & Commit: ", True, NAVY), (f"reports/logs/e2e_jc202401.json (0 secret, che <USER>) | Commit {commit}.", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_04.png",
    )

    # ------------------------------------------------------------------
    # SLIDE 5: 05 / READINESS
    # ------------------------------------------------------------------
    s5 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s5,
        slide_num=5,
        eyebrow="05 / READINESS",
        title="Nghiệm thu thử & kế hoạch P7",
        subtitle="Đánh giá trạng thái sẵn sàng bảo vệ cuối kỳ, tổng hợp issue P0/P1/P2 và hồ sơ bàn giao repository.",
        rows=[
            (
                "Status",
                [
                    [("READY — ", True, GREEN), ("Pipeline chạy 1 lệnh, kiểm thử T01–T06 PASS 6/6, Pytest PASS 33/33, 0 lỗi chặn P0/P1 mở.", False, TEXT)],
                ],
            ),
            (
                "Risk / blocker",
                [
                    [("0 P0/P1 mở ", True, GREEN), ("(ISS-CP6-01/02/03 đã FIXED & retest). ", False, TEXT), ("4 P2 mở ", True, AMBER), ("(không chặn): trạm ngoài JC null name, local swap single-writer, GBFS streaming deferred, E2E warm 1.08x.", False, TEXT)],
                ],
            ),
            (
                "Handover",
                [
                    [("Repo & Docs: ", True, NAVY), ("github.com/Cayder123/CitiBike-StationPulse (2b22481), README.md (5 mục), project.example.yaml, .env.example, checkpoint6.md.", False, TEXT)],
                ],
            ),
            (
                "Next action",
                [
                    [("Kế hoạch P2: ", True, NAVY), ("Ngọc (T-3d), Bản & Doanh (T-2d) hoàn thiện P2; Uyên & Sĩ (T-1d) retest verify_cp6.py + pytest trước Buổi 15.", False, TEXT)],
                ],
            ),
            (
                "Final demo",
                [
                    [("Kịch bản: ", True, NAVY), ("5 phút live: Kiến trúc → .\\run.ps1 → serving_output_sample.md → T05 & test-results.csv → Benchmark. Dự phòng: log thật & PDF.", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_05.png",
    )

    # ------------------------------------------------------------------
    # SLIDE 6: 06 / NEXT ACTION
    # ------------------------------------------------------------------
    s6 = prs.slides.add_slide(blank)
    _populate_slide_frame(
        s6,
        slide_num=6,
        eyebrow="06 / NEXT ACTION",
        title="Kế hoạch hoàn thiện trước Buổi 15",
        subtitle="Phân công rõ người phụ trách, deadline và tiêu chí kiểm chứng trước buổi bảo vệ cuối kỳ (P7).",
        rows=[
            (
                "Việc 1",
                [
                    [("Chốt P0–P1 & Rủi ro ACID (ISS-CP6-05): ", True, NAVY), ("0 P0/P1 mở (đã fix toàn bộ).", False, TEXT)],
                    [("Phụ trách / Hạn / Test: ", True, TEAL), ("Đinh Thiện Bản — trước Buổi 15 T-2 ngày — cập nhật hướng nâng cấp Delta/Postgres & kiểm chứng T04/T05 PASS.", False, TEXT)],
                ],
            ),
            (
                "Việc 2",
                [
                    [("Cải thiện P2 (ISS-CP6-04/06/07): ", True, NAVY), ("Hà Thị Ngọc (T-3 ngày): xử lý trạm ngoài vùng NJ, kiểm tra T03 & SQL NULL=0.", False, TEXT)],
                    [("Benchmark & Streaming bridge: ", True, TEAL), ("Phan Phước Doanh (T-2 ngày): chuẩn bị giải thích scale & chạy ingest_gbfs.py --dry-run (exit 0).", False, TEXT)],
                ],
            ),
            (
                "Demo cuối kỳ",
                [
                    [("Kịch bản live (5 phút): ", True, NAVY), ("Lê Văn Sĩ điều phối demo 1 lệnh .\\run.ps1 trên snapshot JC-202401 + mở kết quả Serving & T05.", False, TEXT)],
                    [("Dự phòng (Fallback): ", True, AMBER), ("Chuẩn bị sẵn reports/logs/e2e_jc202401.log, test-results.csv & checkpoint6.pdf nếu môi trường lớp lỗi.", False, TEXT)],
                ],
            ),
            (
                "Commit cuối",
                [
                    [("Mốc chốt & Kiểm tra chéo: ", True, NAVY), ("Hồ Thị Quỳnh Uyên & Lê Văn Sĩ chốt commit cuối trước Buổi 15 T-1 ngày trên máy sạch.", False, TEXT)],
                    [("Xác nhận đạt: ", True, GREEN), ("Chạy python src/verify_cp6.py (6/6 PASS) & python -m pytest tests -v (33/33 PASSED), git status sạch.", False, TEXT)],
                ],
            ),
        ],
        evidence_png=ASSETS_DIR / "evidence_06.png",
    )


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
    data = _load_data()
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)

    build_slides(prs, data)

    OUT_PPTX.parent.mkdir(parents=True, exist_ok=True)
    prs.save(str(OUT_PPTX))
    export_pdf_via_powerpoint(OUT_PPTX, OUT_PDF)
    print(f"[OK] Saved PPTX (locked backgrounds): {OUT_PPTX}")
    print(f"[OK] Saved PDF  (PowerPoint render) : {OUT_PDF}")


if __name__ == "__main__":
    main()
