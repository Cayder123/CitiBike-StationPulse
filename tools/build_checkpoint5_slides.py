"""Generate the 6-slide Checkpoint 5 presentation in both PDF and PPTX formats."""

from __future__ import annotations

import sys
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.util import Inches, Pt
from reportlab.lib import colors
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PDF_OUT = PROJECT_ROOT / "reports" / "Slide_Thuyet_Trinh_DoAn5_Checkpoint5.pdf"
PPTX_OUT = PROJECT_ROOT / "reports" / "Slide_Thuyet_Trinh_DoAn5_Checkpoint5.pptx"

# Widescreen 16:9 (960 x 540 pt == 13.333 x 7.5 in)
PAGE_W = 960
PAGE_H = 540

NAVY = "#0F2537"
TEAL = "#0E7C86"
AMBER = "#B87A1D"
SLATE = "#4E6478"
LIGHT_BG = "#F4F7F9"
WHITE = "#FFFFFF"
TEXT_DARK = "#102333"
TEXT_MUTED = "#526577"
BORDER = "#D6E0E8"

SLIDES = [
    {
        "kind": "cover",
        "eyebrow": "BUỔI 12  |  DỮ LIỆU LỚN  |  CITIBIKE-STATIONPULSE",
        "title": "Đồ án 5: Storage & Serving",
        "subtitle": "Bronze bất biến • Silver/Gold Parquet có grain rõ • Serving Spark SQL • Benchmark & Rerun",
        "meta": [
            "Repo: github.com/Cayder123/CitiBike-StationPulse  |  Base freeze: CP4 (5a04a04)",
            "Snapshot: JC-202401 (50,661 dòng raw | SHA-256: d59d149f...)",
            "Stack: Python 3.12.10  •  JDK 21.0.13.1  •  PySpark 3.5.10 (local[*])",
        ],
    },
    {
        "kind": "content",
        "section": "01 / KIẾN TRÚC & STORAGE DECISION (PHÚT 0–1.5)",
        "title": "Kiến trúc 4 tầng & Quyết định lưu trữ",
        "subtitle": "Tách dữ liệu gốc, dữ liệu sạch chuẩn hóa và dữ liệu KPI phục vụ truy vấn.",
        "cards": [
            {
                "accent": AMBER,
                "heading": "Bronze → Silver → Gold → Serving",
                "bullets": [
                    "Bronze: Giữ nguyên JC-202401.csv.zip + manifest.json (bất biến, không ghi đè).",
                    "Silver: Parquet (Snappy) — 49,838 dòng sạch (2 files, 2.89 MB) + 823 dòng rejected.",
                    "Gold: 3 bảng Parquet KPI có grain rõ (~244 KB tổng cộng).",
                    "Serving: Spark SQL đọc trực tiếp Gold Parquet (không đọc từ raw).",
                ],
            },
            {
                "accent": TEAL,
                "heading": "Vì sao chọn Parquet & Không Partition?",
                "bullets": [
                    "Parquet giảm 73.90% dung lượng so với CSV (2.89 MB vs 11.08 MB).",
                    "Không partition theo ride_id (tránh ~50k file nhỏ).",
                    "Với 49.8k dòng: unpartitioned (2 files, 1.45 MB/file) tốt hơn partition theo ngày (31 files, 103.8 KB/file, tốn thêm +327.8 KB).",
                    "Khi tăng 100x (~5M dòng): partition year/month + PostgreSQL/ClickHouse serving.",
                ],
            },
        ],
    },
    {
        "kind": "content",
        "section": "02 / SILVER & GOLD CONTRACT (PHÚT 1.5–3)",
        "title": "Schema, Quality Policy & Grain Tầng Gold",
        "subtitle": "Mỗi tầng có hợp đồng đầu vào/đầu ra rõ ràng và không bị double count.",
        "cards": [
            {
                "accent": SLATE,
                "heading": "Silver: Đối soát 50,661 = 49,838 + 823",
                "bullets": [
                    "Dedupe xác định theo ride_id (Window row_number), cast Timestamp/Date/Long.",
                    "Cách ly 823 dòng lỗi vào citibike_trips_rejected kèm reject_reason:",
                    "  • non_positive_duration: 2 dòng  |  same_station_under_1min: 821 dòng.",
                    "Giữ lại 1 chuyến null start_station_id & 167 chuyến null end_station_id (không tự bịa).",
                ],
            },
            {
                "accent": TEAL,
                "heading": "3 Bảng Gold & Khẳng định Chống Double Count",
                "bullets": [
                    "gold_hourly_station_flow: Grain (station_id, ride_date, ride_hour) → 32,677 dòng.",
                    "gold_daily_station_flow: Grain (station_id, ride_date) → 2,636 dòng.",
                    "gold_member_usage: Grain (member_casual, day_type) → 4 dòng (SUM=49,838).",
                    "Broadcast join 127 trạm duy nhất; departures=49,837 & arrivals=49,671 khớp 100%.",
                ],
            },
        ],
    },
    {
        "kind": "content",
        "section": "03 / SERVING & QUALITY EVIDENCE (PHÚT 3–4)",
        "title": "Demo Serving Spark SQL & 5 Cổng Quality Gate",
        "subtitle": "Chạy thật trên snapshot JC-202401, filter ride_date = '2024-01-15'.",
        "cards": [
            {
                "accent": TEAL,
                "heading": "Serving Output (src/serving_query.py)",
                "bullets": [
                    "Đội điều phối — Top thiếu xe: JC115 Grove St PATH (-21), HB202 (-12), JC009 (-8).",
                    "Đội điều phối — Top dư xe: HB102 (+6), JC066 (+6), HB103 (+6), JC110 (+6).",
                    "Product — Member vs Casual: Member weekday 34,136 chuyến (68.49%, 470.59s);",
                    "  Casual weekend 2,175 chuyến (4.36%, 882.33s — dài gần gấp đôi Member).",
                ],
            },
            {
                "accent": AMBER,
                "heading": "Quality Gate & Rerun (--check-rerun: PASS 5/5)",
                "bullets": [
                    "1. Bronze == Accepted + Rejected (50,661 = 49,838 + 823) → PASS.",
                    "2. Silver schema, ride_id unique 100%, không còn chuyến lỗi → PASS.",
                    "3. Gold grain unique 100% cả 3 bảng & tổng KPI khớp Silver → PASS.",
                    "4. Serving SQL khớp Gold theo khóa; 5. Run 1 == Run 2 (SHA-256 logic y hệt) → PASS.",
                ],
            },
        ],
    },
    {
        "kind": "content",
        "section": "04 / BENCHMARK & EXECUTION PLAN (PHÚT 4–5)",
        "title": "Benchmark CSV vs Parquet & Execution Plan",
        "subtitle": "Cùng truy vấn lọc 2024-01-15 (146 dòng), 1 warm-up + 5 lượt đo luân phiên, không .cache().",
        "cards": [
            {
                "accent": TEAL,
                "heading": "Kết quả đo thực tế (reports/benchmark_cp5.csv)",
                "bullets": [
                    "CSV (2 files): 11,077,511 B  |  Median: 0.1622s (CV 20.32%)  |  Base.",
                    "Parquet (2 files): 2,890,997 B  |  Median: 0.1221s (CV 12.71%)  |  -73.90% B, 1.33x.",
                    "Parquet Part. (31 files): 3,218,755 B  |  Median: 0.1166s  |  -70.94% B, 1.39x.",
                    "Giới hạn local[*]: dữ liệu ~3–11 MB nằm trong OS page cache nên ưu tiên kết luận theo dung lượng & plan.",
                ],
            },
            {
                "accent": SLATE,
                "heading": "Tín hiệu Execution Plan (explain('formatted'))",
                "bullets": [
                    "CSV: Batched=false; đọc dòng văn bản và vẫn phải chạy Filter sau Scan.",
                    "Parquet: Batched=true; ReadSchema chỉ đọc đúng 4/18 cột (Column Pruning).",
                    "Parquet: PushedFilters=[IsNotNull(ride_date), EqualTo(ride_date,2024-01-15)].",
                    "Parquet Partitioned: PartitionFilters bỏ qua 30/31 thư mục ngày, xóa node Filter.",
                ],
            },
        ],
    },
    {
        "kind": "content",
        "section": "05 / PHẢN BIỆN & CẦU NỐI BUỔI 13–14 (PHÚT 5–6)",
        "title": "Rủi ro vận hành, Phản biện & Hướng Streaming",
        "subtitle": "Sẵn sàng mở rộng sang dữ liệu GBFS thời gian thực mà giữ nguyên Gold contract.",
        "cards": [
            {
                "accent": AMBER,
                "heading": "Rủi ro & Cách trả lời phản biện nhanh",
                "bullets": [
                    "Rủi ro local overwrite không có ACID như Delta Lake → kiểm chứng bằng quality_gate_cp5.py.",
                    "Chạy lại 2 lần cùng snapshot → SHA-256 Bronze & 5 bảng Silver/Gold giống hệt 100%.",
                    "Không double count nhờ dedupe ride_id + broadcast 127 trạm unique + kiểm soát grain.",
                    "Tăng 100x: partition year/month (64–128 MB/file) + Serving DB chuyên dụng.",
                ],
            },
            {
                "accent": TEAL,
                "heading": "Cầu nối Buổi 13–14 (Kafka + Structured Streaming)",
                "bullets": [
                    "Nguồn streaming: GBFS station_status & station_information (đã có src/ingest_gbfs.py).",
                    "Độ trễ mục tiêu: 60 giây (khớp TTL của GBFS feed) qua Kafka micro-batch.",
                    "Giữ nguyên Gold contract (station_id, timestamp, departures/arrivals/net_flow).",
                    "Tái lập toàn bộ: storage_pipeline.py → quality_gate_cp5.py → serving_query.py → benchmark_cp5.py.",
                ],
            },
        ],
    },
]


def _register_pdf_fonts() -> None:
    pdfmetrics.registerFont(TTFont("Arial", r"C:\Windows\Fonts\arial.ttf"))
    pdfmetrics.registerFont(TTFont("Arial-Bold", r"C:\Windows\Fonts\arialbd.ttf"))


def _wrap_text(c: canvas.Canvas, text: str, font: str, size: int, max_width: float) -> list[str]:
    words = text.split(" ")
    lines: list[str] = []
    cur = ""
    for w in words:
        trial = w if not cur else f"{cur} {w}"
        if c.stringWidth(trial, font, size) <= max_width:
            cur = trial
        else:
            if cur:
                lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    return lines


def build_pdf(out_path: Path) -> None:
    _register_pdf_fonts()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    c = canvas.Canvas(str(out_path), pagesize=(PAGE_W, PAGE_H))
    total = len(SLIDES)

    for idx, slide in enumerate(SLIDES, start=1):
        if slide["kind"] == "cover":
            c.setFillColor(colors.HexColor(NAVY))
            c.rect(0, 0, PAGE_W, PAGE_H, stroke=0, fill=1)

            c.setFillColor(colors.HexColor(TEAL))
            c.rect(48, 86, 8, 370, stroke=0, fill=1)

            c.setFont("Arial-Bold", 13)
            c.drawString(76, 438, slide["eyebrow"])

            c.setFillColor(colors.HexColor(WHITE))
            c.setFont("Arial-Bold", 36)
            c.drawString(76, 365, slide["title"])

            c.setFillColor(colors.HexColor("#D8E6F0"))
            c.setFont("Arial", 16)
            c.drawString(76, 315, slide["subtitle"])

            y = 225
            c.setFont("Arial", 13)
            c.setFillColor(colors.HexColor("#9CC7D4"))
            for line in slide["meta"]:
                c.drawString(76, y, line)
                y -= 28

            c.setFont("Arial", 11)
            c.setFillColor(colors.HexColor("#8CA6B8"))
            c.drawString(76, 42, "PROJECT WORKSHOP  •  CHECKPOINT 5  •  6-MINUTE PITCH")
            c.drawRightString(PAGE_W - 44, 42, f"0{idx} / 0{total}")
        else:
            c.setFillColor(colors.HexColor(LIGHT_BG))
            c.rect(0, 0, PAGE_W, PAGE_H, stroke=0, fill=1)

            c.setFillColor(colors.HexColor(TEAL))
            c.setFont("Arial-Bold", 11)
            c.drawString(48, PAGE_H - 42, slide["section"])

            c.setFillColor(colors.HexColor(TEXT_DARK))
            c.setFont("Arial-Bold", 25)
            c.drawString(48, PAGE_H - 76, slide["title"])

            c.setStrokeColor(colors.HexColor(TEAL))
            c.setLineWidth(2.2)
            c.line(48, PAGE_H - 90, PAGE_W - 48, PAGE_H - 90)

            c.setFillColor(colors.HexColor(TEXT_MUTED))
            c.setFont("Arial", 13)
            c.drawString(48, PAGE_H - 114, slide["subtitle"])

            card_w = (PAGE_W - 48 * 2 - 24) / 2
            card_h = 330
            card_y = 66

            for col_idx, card in enumerate(slide["cards"]):
                cx = 48 + col_idx * (card_w + 24)
                c.setFillColor(colors.HexColor(WHITE))
                c.setStrokeColor(colors.HexColor(BORDER))
                c.setLineWidth(1)
                c.rect(cx, card_y, card_w, card_h, stroke=1, fill=1)

                c.setFillColor(colors.HexColor(card["accent"]))
                c.rect(cx, card_y + card_h - 6, card_w, 6, stroke=0, fill=1)

                c.setFillColor(colors.HexColor(TEXT_DARK))
                c.setFont("Arial-Bold", 15)
                c.drawString(cx + 20, card_y + card_h - 34, card["heading"])

                ty = card_y + card_h - 66
                c.setFont("Arial", 12)
                c.setFillColor(colors.HexColor("#22384A"))
                for b in card["bullets"]:
                    is_sub = b.startswith("  ")
                    prefix = "" if is_sub else "•  "
                    wrapped = _wrap_text(c, prefix + b.strip(), "Arial", 12, card_w - 44)
                    for w_idx, wline in enumerate(wrapped):
                        indent = 16 if (is_sub or w_idx > 0) else 0
                        c.drawString(cx + 20 + indent, ty, wline)
                        ty -= 18
                    ty -= 8

            c.setFillColor(colors.HexColor(TEXT_MUTED))
            c.setFont("Arial", 10)
            c.drawString(48, 28, "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE")
            c.drawRightString(PAGE_W - 48, 28, f"0{idx} / 0{total}")

        c.showPage()

    c.save()


def _rgb(hex_color: str) -> RGBColor:
    h = hex_color.lstrip("#")
    return RGBColor(int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16))


def build_pptx(out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    for idx, slide_data in enumerate(SLIDES, start=1):
        slide = prs.slides.add_slide(blank)

        if slide_data["kind"] == "cover":
            bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
            bg.fill.solid()
            bg.fill.fore_color.rgb = _rgb(NAVY)
            bg.line.fill.background()

            bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.65), Inches(1.1), Inches(0.11), Inches(5.1))
            bar.fill.solid()
            bar.fill.fore_color.rgb = _rgb(TEAL)
            bar.line.fill.background()

            tb = slide.shapes.add_textbox(Inches(1.05), Inches(1.1), Inches(11.4), Inches(5.4))
            tf = tb.text_frame
            tf.word_wrap = True

            p0 = tf.paragraphs[0]
            p0.text = slide_data["eyebrow"]
            p0.font.name = "Arial"
            p0.font.size = Pt(13)
            p0.font.bold = True
            p0.font.color.rgb = _rgb(TEAL)

            p1 = tf.add_paragraph()
            p1.text = slide_data["title"]
            p1.space_before = Pt(22)
            p1.font.name = "Arial"
            p1.font.size = Pt(38)
            p1.font.bold = True
            p1.font.color.rgb = _rgb(WHITE)

            p2 = tf.add_paragraph()
            p2.text = slide_data["subtitle"]
            p2.space_before = Pt(14)
            p2.font.name = "Arial"
            p2.font.size = Pt(17)
            p2.font.color.rgb = _rgb("#D8E6F0")

            for m_idx, line in enumerate(slide_data["meta"]):
                pm = tf.add_paragraph()
                pm.text = line
                pm.space_before = Pt(34 if m_idx == 0 else 10)
                pm.font.name = "Arial"
                pm.font.size = Pt(13)
                pm.font.color.rgb = _rgb("#9CC7D4")

            foot = slide.shapes.add_textbox(Inches(1.05), Inches(6.75), Inches(11.4), Inches(0.4))
            fp = foot.text_frame.paragraphs[0]
            fp.text = f"PROJECT WORKSHOP  •  CHECKPOINT 5  •  0{idx} / 0{len(SLIDES)}"
            fp.font.name = "Arial"
            fp.font.size = Pt(11)
            fp.font.color.rgb = _rgb("#8CA6B8")
        else:
            bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
            bg.fill.solid()
            bg.fill.fore_color.rgb = _rgb(LIGHT_BG)
            bg.line.fill.background()

            hdr = slide.shapes.add_textbox(Inches(0.65), Inches(0.35), Inches(12.0), Inches(1.35))
            htf = hdr.text_frame
            htf.word_wrap = True
            p0 = htf.paragraphs[0]
            p0.text = slide_data["section"]
            p0.font.name = "Arial"
            p0.font.size = Pt(11)
            p0.font.bold = True
            p0.font.color.rgb = _rgb(TEAL)

            p1 = htf.add_paragraph()
            p1.text = slide_data["title"]
            p1.space_before = Pt(4)
            p1.font.name = "Arial"
            p1.font.size = Pt(25)
            p1.font.bold = True
            p1.font.color.rgb = _rgb(TEXT_DARK)

            p2 = htf.add_paragraph()
            p2.text = slide_data["subtitle"]
            p2.space_before = Pt(10)
            p2.font.name = "Arial"
            p2.font.size = Pt(13)
            p2.font.color.rgb = _rgb(TEXT_MUTED)

            rule = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0.65), Inches(1.22), Inches(12.03), Inches(0.03))
            rule.fill.solid()
            rule.fill.fore_color.rgb = _rgb(TEAL)
            rule.line.fill.background()

            for col_idx, card in enumerate(slide_data["cards"]):
                cx = Inches(0.65 + col_idx * 6.18)
                cy = Inches(1.88)
                cw = Inches(5.85)
                ch = Inches(4.7)

                box = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, cx, cy, cw, ch)
                box.fill.solid()
                box.fill.fore_color.rgb = _rgb(WHITE)
                box.line.color.rgb = _rgb(BORDER)

                top_bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, cx, cy, cw, Inches(0.08))
                top_bar.fill.solid()
                top_bar.fill.fore_color.rgb = _rgb(card["accent"])
                top_bar.line.fill.background()

                ctb = slide.shapes.add_textbox(cx + Inches(0.25), cy + Inches(0.22), cw - Inches(0.5), ch - Inches(0.4))
                ctf = ctb.text_frame
                ctf.word_wrap = True
                ctf.vertical_anchor = MSO_ANCHOR.TOP

                ch_p = ctf.paragraphs[0]
                ch_p.text = card["heading"]
                ch_p.font.name = "Arial"
                ch_p.font.size = Pt(15)
                ch_p.font.bold = True
                ch_p.font.color.rgb = _rgb(TEXT_DARK)

                for b in card["bullets"]:
                    bp = ctf.add_paragraph()
                    bp.text = b if b.startswith("  ") else f"•  {b}"
                    bp.space_before = Pt(12)
                    bp.font.name = "Arial"
                    bp.font.size = Pt(12)
                    bp.font.color.rgb = _rgb("#22384A")

            foot_l = slide.shapes.add_textbox(Inches(0.65), Inches(6.85), Inches(9.5), Inches(0.35))
            flp = foot_l.text_frame.paragraphs[0]
            flp.text = "BIG DATA / BUỔI 12 / CHECKPOINT 5 — CITIBIKE STATIONPULSE"
            flp.font.name = "Arial"
            flp.font.size = Pt(10)
            flp.font.color.rgb = _rgb(TEXT_MUTED)

            foot_r = slide.shapes.add_textbox(Inches(11.0), Inches(6.85), Inches(1.68), Inches(0.35))
            frp = foot_r.text_frame.paragraphs[0]
            frp.alignment = PP_ALIGN.RIGHT
            frp.text = f"0{idx} / 0{len(SLIDES)}"
            frp.font.name = "Arial"
            frp.font.size = Pt(10)
            frp.font.color.rgb = _rgb(TEXT_MUTED)

    prs.save(str(out_path))


def main() -> None:
    build_pdf(PDF_OUT)
    build_pptx(PPTX_OUT)
    print(f"[OK] Generated PDF : {PDF_OUT}")
    print(f"[OK] Generated PPTX: {PPTX_OUT}")


if __name__ == "__main__":
    main()
