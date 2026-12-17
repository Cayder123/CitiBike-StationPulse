"""Checkpoint 5 Serving Layer: Real Spark SQL business queries over Gold Parquet tables."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.spark_runtime import PROJECT_ROOT, configure_windows_spark_env, create_spark_session

DEFAULT_GOLD_DIR = PROJECT_ROOT / "data" / "gold"
DEFAULT_SNAPSHOT = "JC-202401"


def _rows_to_dicts(df) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in df.collect()]


def _format_md_table(columns: list[str], rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "_Không có dữ liệu phù hợp bộ lọc._"
    header = "| " + " | ".join(columns) + " |"
    sep = "| " + " | ".join(["---"] * len(columns)) + " |"
    lines = [header, sep]
    for row in rows:
        vals = []
        for col_name in columns:
            v = row.get(col_name)
            vals.append("" if v is None else str(v))
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines)


def execute_serving_queries(
    spark,
    gold_dir: Path = DEFAULT_GOLD_DIR,
    target_date: str = "2024-01-15",
    top_n: int = 5,
    all_dates: bool = False,
    snapshot_label: str = DEFAULT_SNAPSHOT,
) -> dict[str, Any]:
    """Register Gold Parquet tables as Spark SQL temp views and execute serving queries."""
    hourly_dir = gold_dir / "gold_hourly_station_flow"
    daily_dir = gold_dir / "gold_daily_station_flow"
    member_dir = gold_dir / "gold_member_usage"

    for p in (hourly_dir, daily_dir, member_dir):
        if not p.exists():
            raise FileNotFoundError(
                f"Gold Parquet table not found: {p}. Run src/storage_pipeline.py first."
            )

    spark.read.parquet(str(hourly_dir)).createOrReplaceTempView("gold_hourly_station_flow")
    spark.read.parquet(str(daily_dir)).createOrReplaceTempView("gold_daily_station_flow")
    spark.read.parquet(str(member_dir)).createOrReplaceTempView("gold_member_usage")

    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    filter_label = f"Toàn bộ snapshot {snapshot_label}" if all_dates else f"ride_date = '{target_date}'"

    if all_dates:
        station_cte = """
        SELECT
            station_id,
            MAX(station_name) AS station_name,
            SUM(departures) AS departures,
            SUM(arrivals) AS arrivals,
            SUM(net_flow) AS net_flow
        FROM gold_daily_station_flow
        GROUP BY station_id
        """
        peak_sql = f"""
        SELECT
            station_id,
            station_name,
            CAST(ride_date AS STRING) AS ride_date,
            ride_hour,
            day_type,
            departures,
            arrivals,
            (departures + arrivals) AS total_activity,
            net_flow
        FROM gold_hourly_station_flow
        ORDER BY total_activity DESC, departures DESC, station_id ASC
        LIMIT {int(top_n)}
        """
    else:
        station_cte = f"""
        SELECT
            station_id,
            station_name,
            departures,
            arrivals,
            net_flow
        FROM gold_daily_station_flow
        WHERE ride_date = DATE '{target_date}'
        """
        peak_sql = f"""
        SELECT
            station_id,
            station_name,
            CAST(ride_date AS STRING) AS ride_date,
            ride_hour,
            day_type,
            departures,
            arrivals,
            (departures + arrivals) AS total_activity,
            net_flow
        FROM gold_hourly_station_flow
        WHERE ride_date = DATE '{target_date}'
        ORDER BY total_activity DESC, departures DESC, station_id ASC
        LIMIT {int(top_n)}
        """

    deficit_sql = f"""
    WITH scoped AS ({station_cte})
    SELECT station_id, station_name, departures, arrivals, net_flow
    FROM scoped
    ORDER BY net_flow ASC, departures DESC, station_id ASC
    LIMIT {int(top_n)}
    """

    surplus_sql = f"""
    WITH scoped AS ({station_cte})
    SELECT station_id, station_name, departures, arrivals, net_flow
    FROM scoped
    ORDER BY net_flow DESC, arrivals DESC, station_id ASC
    LIMIT {int(top_n)}
    """

    member_sql = """
    SELECT
        member_casual,
        day_type,
        total_trips,
        pct_of_total_trips,
        avg_duration_sec,
        ROUND(avg_duration_sec / 60.0, 2) AS avg_duration_min
    FROM gold_member_usage
    ORDER BY member_casual ASC, day_type ASC
    """

    deficit_df = spark.sql(deficit_sql)
    surplus_df = spark.sql(surplus_sql)
    member_df = spark.sql(member_sql)
    peak_df = spark.sql(peak_sql)

    return {
        "snapshot": snapshot_label,
        "executed_at_utc": run_ts,
        "filter_applied": filter_label,
        "target_date": None if all_dates else target_date,
        "top_n": top_n,
        "queries": {
            "deficit_stations": {
                "title": f"Query 1A: Top {top_n} Trạm Thiếu Xe Nhiều Nhất (Net-Flow Âm Sâu Nhất)",
                "business_user": "Đội điều phối xe (Citi Bike Rebalancing Operations)",
                "source_table": "gold_daily_station_flow (grain: station_id x ride_date)",
                "units": "departures (chuyến), arrivals (chuyến), net_flow (chuyến = arrivals - departures)",
                "columns": ["station_id", "station_name", "departures", "arrivals", "net_flow"],
                "rows": _rows_to_dicts(deficit_df),
                "df": deficit_df,
            },
            "surplus_stations": {
                "title": f"Query 1B: Top {top_n} Trạm Dư Xe Nhiều Nhất (Net-Flow Dương Cao Nhất)",
                "business_user": "Đội điều phối xe (Citi Bike Rebalancing Operations)",
                "source_table": "gold_daily_station_flow (grain: station_id x ride_date)",
                "units": "departures (chuyến), arrivals (chuyến), net_flow (chuyến = arrivals - departures)",
                "columns": ["station_id", "station_name", "departures", "arrivals", "net_flow"],
                "rows": _rows_to_dicts(surplus_df),
                "df": surplus_df,
            },
            "member_usage": {
                "title": "Query 2: Hành Vi & Tỷ Trọng Người Dùng (Member vs Casual x Weekday vs Weekend)",
                "business_user": "Nhóm Product & Capacity Planning",
                "source_table": "gold_member_usage (grain: member_casual x day_type)",
                "units": "total_trips (chuyến), pct_of_total_trips (%), avg_duration_sec (giây), avg_duration_min (phút)",
                "columns": [
                    "member_casual",
                    "day_type",
                    "total_trips",
                    "pct_of_total_trips",
                    "avg_duration_sec",
                    "avg_duration_min",
                ],
                "rows": _rows_to_dicts(member_df),
                "df": member_df,
            },
            "peak_station_hours": {
                "title": f"Query 3: Top {top_n} Khung Giờ Hoạt Động Cao Điểm Theo Trạm",
                "business_user": "Đội vận hành trạm theo khung giờ",
                "source_table": "gold_hourly_station_flow (grain: station_id x ride_date x ride_hour)",
                "units": "departures, arrivals, total_activity, net_flow (chuyến), ride_hour (0-23 giờ địa phương)",
                "columns": [
                    "station_id",
                    "station_name",
                    "ride_date",
                    "ride_hour",
                    "day_type",
                    "departures",
                    "arrivals",
                    "total_activity",
                    "net_flow",
                ],
                "rows": _rows_to_dicts(peak_df),
                "df": peak_df,
            },
        },
    }


def render_serving_markdown(result: dict[str, Any]) -> str:
    """Format serving query outputs into a reproducible Markdown artifact."""
    lines = [
        "# KẾT QUẢ SERVING LAYER (SPARK SQL TRÊN GOLD PARQUET)",
        "",
        f"- **Snapshot:** `{result['snapshot']}`",
        f"- **Filter áp dụng:** `{result['filter_applied']}`",
        f"- **Thời điểm chạy (Timestamp):** `{result['executed_at_utc']}`",
        "- **Engine:** Apache Spark SQL (`local[*]`) đọc trực tiếp từ `data/gold/*.parquet`",
        "",
    ]
    for key in ("deficit_stations", "surplus_stations", "member_usage", "peak_station_hours"):
        q = result["queries"][key]
        lines.extend(
            [
                f"## {q['title']}",
                f"- **Người dùng nghiệp vụ:** {q['business_user']}",
                f"- **Bảng nguồn & Grain:** `{q['source_table']}`",
                f"- **Đơn vị đo:** {q['units']}",
                "",
                _format_md_table(q["columns"], q["rows"]),
                "",
            ]
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpoint 5 Serving Layer (Spark SQL over Gold Parquet)")
    parser.add_argument("--gold-dir", type=Path, default=DEFAULT_GOLD_DIR)
    parser.add_argument("--date", default="2024-01-15", help="Target ride_date YYYY-MM-DD (default: 2024-01-15)")
    parser.add_argument("--all-dates", action="store_true", help="Aggregate across all dates in snapshot JC-202401")
    parser.add_argument("--top-n", type=int, default=5, help="Number of top stations to return")
    parser.add_argument(
        "--output-md",
        type=Path,
        default=None,
        help="Optional Markdown file path to save serving results (e.g. reports/serving_output_sample.md)",
    )
    args = parser.parse_args()

    if args.top_n < 1:
        parser.error("--top-n must be >= 1")

    configure_windows_spark_env()
    spark = create_spark_session(app_name="CitiBike-StationPulse-CP5-Serving", shuffle_partitions=4)
    try:
        result = execute_serving_queries(
            spark,
            gold_dir=args.gold_dir,
            target_date=args.date,
            top_n=args.top_n,
            all_dates=args.all_dates,
        )

        print("=" * 72)
        print("CITIBIKE STATIONPULSE — SERVING LAYER OUTPUT (SPARK SQL)")
        print(f"Snapshot: {result['snapshot']} | Filter: {result['filter_applied']} | Timestamp: {result['executed_at_utc']}")
        print("=" * 72)

        for key in ("deficit_stations", "surplus_stations", "member_usage", "peak_station_hours"):
            q = result["queries"][key]
            print(f"\n>>> {q['title']}")
            print(f"    Business User: {q['business_user']}")
            print(f"    Input Table  : {q['source_table']}")
            print(f"    Units        : {q['units']}")
            q["df"].show(args.top_n + 5, truncate=False)

        if args.output_md is not None:
            args.output_md.parent.mkdir(parents=True, exist_ok=True)
            args.output_md.write_text(render_serving_markdown(result), encoding="utf-8")
            print(f"[SAVED] Serving Markdown output: {args.output_md}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
