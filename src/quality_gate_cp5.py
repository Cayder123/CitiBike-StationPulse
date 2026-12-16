"""Checkpoint 5 Comprehensive Quality Gate & Rerun Idempotency Verifier."""

from __future__ import annotations

import argparse
import hashlib
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.hashing import calculate_sha256_file
from src.common.schemas import (
    GOLD_DAILY_STATION_FLOW_SCHEMA,
    GOLD_HOURLY_STATION_FLOW_SCHEMA,
    GOLD_MEMBER_USAGE_SCHEMA,
    SILVER_TRIPS_SCHEMA,
)
from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    extract_zip_csv,
    measure_data_files,
    resolve_latest_trips_zip,
)
from src.serving_query import execute_serving_queries
from src.storage_pipeline import DEFAULT_GOLD_DIR, DEFAULT_SILVER_DIR, read_raw_trips

DEFAULT_REPORT_MD = PROJECT_ROOT / "reports" / "quality_report_cp5.md"


def _schema_signature(schema) -> list[tuple[str, str]]:
    return [(f.name, f.dataType.simpleString()) for f in schema.fields]


def _logical_table_digest(df: DataFrame, order_cols: list[str]) -> str:
    """Compute a deterministic SHA-256 digest of a table's logical rows independent of file layout."""
    ordered = df.select(df.columns).orderBy(*order_cols)
    hasher = hashlib.sha256()
    hasher.update(",".join(df.columns).encode("utf-8"))
    for row in ordered.toLocalIterator():
        line = "|".join("" if v is None else repr(v) for v in row)
        hasher.update(b"\n")
        hasher.update(line.encode("utf-8"))
    return hasher.hexdigest()


def _snapshot_medallion_state(spark, silver_dir: Path, gold_dir: Path) -> dict[str, dict[str, Any]]:
    silver_df = spark.read.parquet(str(silver_dir / "citibike_trips"))
    rejected_df = spark.read.parquet(str(silver_dir / "citibike_trips_rejected"))
    hourly_df = spark.read.parquet(str(gold_dir / "gold_hourly_station_flow"))
    daily_df = spark.read.parquet(str(gold_dir / "gold_daily_station_flow"))
    member_df = spark.read.parquet(str(gold_dir / "gold_member_usage"))

    return {
        "silver_trips": {
            "count": silver_df.count(),
            "digest": _logical_table_digest(silver_df, ["ride_id"]),
        },
        "silver_rejected": {
            "count": rejected_df.count(),
            "digest": _logical_table_digest(rejected_df, ["ride_id", "started_at", "reject_reason"]),
        },
        "gold_hourly_station_flow": {
            "count": hourly_df.count(),
            "departures_sum": hourly_df.agg(F.sum("departures")).collect()[0][0],
            "arrivals_sum": hourly_df.agg(F.sum("arrivals")).collect()[0][0],
            "net_flow_sum": hourly_df.agg(F.sum("net_flow")).collect()[0][0],
            "digest": _logical_table_digest(hourly_df, ["station_id", "ride_date", "ride_hour"]),
        },
        "gold_daily_station_flow": {
            "count": daily_df.count(),
            "departures_sum": daily_df.agg(F.sum("departures")).collect()[0][0],
            "arrivals_sum": daily_df.agg(F.sum("arrivals")).collect()[0][0],
            "net_flow_sum": daily_df.agg(F.sum("net_flow")).collect()[0][0],
            "digest": _logical_table_digest(daily_df, ["station_id", "ride_date"]),
        },
        "gold_member_usage": {
            "count": member_df.count(),
            "trips_sum": member_df.agg(F.sum("total_trips")).collect()[0][0],
            "duration_sum": member_df.agg(F.sum("total_duration_sec")).collect()[0][0],
            "digest": _logical_table_digest(member_df, ["member_casual", "day_type"]),
        },
    }


def evaluate_quality_gates(
    spark,
    raw_zip: Path,
    silver_dir: Path = DEFAULT_SILVER_DIR,
    gold_dir: Path = DEFAULT_GOLD_DIR,
    target_date: str = "2024-01-15",
) -> dict[str, Any]:
    """Run Gates 1-4 (Reconciliation, Silver, Gold Grain & KPI, Serving) and collect metrics."""
    checks: list[dict[str, str]] = []

    def record(gate: str, name: str, passed: bool, detail: str) -> None:
        checks.append(
            {
                "gate": gate,
                "check": name,
                "status": "PASS" if passed else "FAIL",
                "detail": detail,
            }
        )

    # Gate 1: Bronze -> Silver Input Reconciliation
    temp_dir, csv_path = extract_zip_csv(raw_zip)
    try:
        raw_df = read_raw_trips(spark, csv_path)
        bronze_count = raw_df.count()
    finally:
        temp_dir.cleanup()

    silver_df = spark.read.parquet(str(silver_dir / "citibike_trips"))
    rejected_df = spark.read.parquet(str(silver_dir / "citibike_trips_rejected"))

    silver_count = silver_df.count()
    rejected_count = rejected_df.count()
    reject_breakdown = [
        (r["reject_reason"], r["count"])
        for r in rejected_df.groupBy("reject_reason").count().orderBy("reject_reason").collect()
    ]
    record(
        "1. Bronze -> Silver",
        "Input = Accepted + Rejected",
        bronze_count == silver_count + rejected_count,
        f"Bronze={bronze_count:,}, Accepted={silver_count:,}, Rejected={rejected_count:,} ({reject_breakdown})",
    )

    # Gate 2: Silver Schema, Uniqueness & Business Rules
    silver_schema_ok = _schema_signature(silver_df.schema) == _schema_signature(SILVER_TRIPS_SCHEMA)
    record(
        "2. Silver Gate",
        "Parquet schema matches contract",
        silver_schema_ok,
        f"Columns={len(silver_df.columns)}",
    )

    null_ride_id = silver_df.filter(F.col("ride_id").isNull()).count()
    distinct_ride_id = silver_df.select("ride_id").distinct().count()
    invalid_ts = silver_df.filter(
        F.col("started_at").isNull()
        | F.col("ended_at").isNull()
        | (F.col("ended_at") <= F.col("started_at"))
        | (F.col("duration_sec") <= 0)
    ).count()
    leaked_short_same_station = silver_df.filter(
        F.col("start_station_id").isNotNull()
        & F.col("end_station_id").isNotNull()
        & (F.col("start_station_id") == F.col("end_station_id"))
        & (F.col("duration_sec") < 60)
    ).count()

    record(
        "2. Silver Gate",
        "ride_id unique & non-null",
        null_ride_id == 0 and distinct_ride_id == silver_count,
        f"null={null_ride_id}, distinct={distinct_ride_id:,} vs total={silver_count:,}",
    )
    record(
        "2. Silver Gate",
        "Valid timestamps & cleaning rules",
        invalid_ts == 0 and leaked_short_same_station == 0,
        f"invalid_ts={invalid_ts}, same_station_<60s={leaked_short_same_station}",
    )

    # Gate 3: Gold Schema, Grain Uniqueness & Zero Double Count
    hourly_df = spark.read.parquet(str(gold_dir / "gold_hourly_station_flow"))
    daily_df = spark.read.parquet(str(gold_dir / "gold_daily_station_flow"))
    member_df = spark.read.parquet(str(gold_dir / "gold_member_usage"))

    gold_schemas_ok = (
        _schema_signature(hourly_df.schema) == _schema_signature(GOLD_HOURLY_STATION_FLOW_SCHEMA)
        and _schema_signature(daily_df.schema) == _schema_signature(GOLD_DAILY_STATION_FLOW_SCHEMA)
        and _schema_signature(member_df.schema) == _schema_signature(GOLD_MEMBER_USAGE_SCHEMA)
    )
    record("3. Silver -> Gold", "All 3 Gold schemas match contract", gold_schemas_ok, "Hourly, Daily, Member schemas")

    hourly_cnt = hourly_df.count()
    hourly_grain = hourly_df.select("station_id", "ride_date", "ride_hour").distinct().count()
    daily_cnt = daily_df.count()
    daily_grain = daily_df.select("station_id", "ride_date").distinct().count()
    member_cnt = member_df.count()
    member_grain = member_df.select("member_casual", "day_type").distinct().count()

    record(
        "3. Silver -> Gold",
        "Grain uniqueness on all 3 Gold tables",
        hourly_cnt == hourly_grain and daily_cnt == daily_grain and member_cnt == member_grain,
        f"Hourly={hourly_cnt}/{hourly_grain}, Daily={daily_cnt}/{daily_grain}, Member={member_cnt}/{member_grain}",
    )

    silver_dep_expected = silver_df.filter(F.col("start_station_id").isNotNull()).count()
    silver_arr_expected = silver_df.filter(F.col("end_station_id").isNotNull()).count()
    silver_null_start = silver_df.filter(F.col("start_station_id").isNull()).count()
    silver_null_end = silver_df.filter(F.col("end_station_id").isNull()).count()

    h_sums = hourly_df.agg(F.sum("departures"), F.sum("arrivals"), F.sum("net_flow")).collect()[0]
    d_sums = daily_df.agg(F.sum("departures"), F.sum("arrivals"), F.sum("net_flow")).collect()[0]
    m_sum = member_df.agg(F.sum("total_trips")).collect()[0][0]

    reconcile_ok = (
        h_sums[0] == silver_dep_expected
        and d_sums[0] == silver_dep_expected
        and h_sums[1] == silver_arr_expected
        and d_sums[1] == silver_arr_expected
        and h_sums[2] == silver_arr_expected - silver_dep_expected
        and d_sums[2] == silver_arr_expected - silver_dep_expected
        and m_sum == silver_count
    )
    record(
        "3. Silver -> Gold",
        "Anti-double-count KPI reconciliation",
        reconcile_ok,
        (
            f"Member sum={m_sum:,} vs Silver={silver_count:,}; "
            f"Departures={d_sums[0]:,} (expected {silver_dep_expected:,}, null_start={silver_null_start}); "
            f"Arrivals={d_sums[1]:,} (expected {silver_arr_expected:,}, null_end={silver_null_end}); "
            f"NetFlow={d_sums[2]:,}"
        ),
    )

    # Gate 4: Serving Verification against Gold
    serving_res = execute_serving_queries(spark, gold_dir=gold_dir, target_date=target_date, top_n=5)
    deficit_rows = serving_res["queries"]["deficit_stations"]["rows"]
    surplus_rows = serving_res["queries"]["surplus_stations"]["rows"]
    member_rows = serving_res["queries"]["member_usage"]["rows"]

    gold_day_lookup = {
        r["station_id"]: (r["departures"], r["arrivals"], r["net_flow"])
        for r in daily_df.filter(F.col("ride_date") == F.lit(target_date)).collect()
    }
    serving_station_match = bool(deficit_rows and surplus_rows) and all(
        gold_day_lookup.get(r["station_id"]) == (r["departures"], r["arrivals"], r["net_flow"])
        for r in (deficit_rows + surplus_rows)
    )
    gold_member_lookup = {
        (r["member_casual"], r["day_type"]): r["total_trips"]
        for r in member_df.collect()
    }
    serving_member_match = bool(member_rows) and all(
        gold_member_lookup.get((r["member_casual"], r["day_type"])) == r["total_trips"]
        for r in member_rows
    )
    record(
        "4. Serving Gate",
        f"Serving SQL matches Gold for {target_date}",
        serving_station_match and serving_member_match,
        f"Verified {len(deficit_rows)} deficit, {len(surplus_rows)} surplus, {len(member_rows)} member rows by key",
    )

    file_stats = {
        "bronze_zip_bytes": raw_zip.stat().st_size,
        "silver_trips": measure_data_files(silver_dir / "citibike_trips", (".parquet",)),
        "silver_rejected": measure_data_files(silver_dir / "citibike_trips_rejected", (".parquet",)),
        "gold_hourly": measure_data_files(gold_dir / "gold_hourly_station_flow", (".parquet",)),
        "gold_daily": measure_data_files(gold_dir / "gold_daily_station_flow", (".parquet",)),
        "gold_member": measure_data_files(gold_dir / "gold_member_usage", (".parquet",)),
    }

    return {
        "checks": checks,
        "bronze_count": bronze_count,
        "silver_count": silver_count,
        "rejected_count": rejected_count,
        "reject_breakdown": reject_breakdown,
        "file_stats": file_stats,
        "all_passed": all(c["status"] == "PASS" for c in checks),
    }


def render_quality_report_md(
    raw_zip: Path,
    bronze_sha256_before: str,
    result: dict[str, Any],
    rerun_info: dict[str, Any] | None,
) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    overall = "PASS" if result["all_passed"] and (rerun_info is None or rerun_info["passed"]) else "FAIL"
    lines = [
        "# BÁO CÁO QUALITY GATE & RERUN IDEMPOTENCY (CHECKPOINT 5)",
        "",
        f"- **Thời điểm kiểm tra:** `{ts}`",
        f"- **Bronze Snapshot:** `{raw_zip}`",
        f"- **Bronze SHA-256:** `{bronze_sha256_before}`",
        f"- **Trạng thái tổng thể:** **{overall}**",
        "",
        "## 1. Kết Quả Kiểm Tra 5 Cổng Chất Lượng",
        "",
        "| Gate | Tiêu chí kiểm tra | Trạng thái | Chi tiết đối soát |",
        "| :--- | :--- | :---: | :--- |",
    ]
    for c in result["checks"]:
        lines.append(f"| {c['gate']} | {c['check']} | **{c['status']}** | {c['detail']} |")

    if rerun_info is not None:
        lines.append(
            f"| 5. Rerun Gate | Chạy lại 2 lần cùng snapshot (idempotency) | "
            f"**{'PASS' if rerun_info['passed'] else 'FAIL'}** | {rerun_info['detail']} |"
        )

    lines.extend(
        [
            "",
            "## 2. Thống Kê Kích Thước & Số File Thực Tế (Storage Layout)",
            "",
            "| Tầng / Bảng | Số file dữ liệu | Tổng dung lượng (bytes) | Trung bình bytes/file |",
            "| :--- | :---: | :---: | :---: |",
            f"| Bronze (`JC-202401` ZIP) | 1 | {result['file_stats']['bronze_zip_bytes']:,} | {result['file_stats']['bronze_zip_bytes']:,} |",
        ]
    )
    for key, label in (
        ("silver_trips", "Silver: `citibike_trips` (Parquet)"),
        ("silver_rejected", "Silver: `citibike_trips_rejected` (Parquet)"),
        ("gold_hourly", "Gold: `gold_hourly_station_flow` (Parquet)"),
        ("gold_daily", "Gold: `gold_daily_station_flow` (Parquet)"),
        ("gold_member", "Gold: `gold_member_usage` (Parquet)"),
    ):
        st = result["file_stats"][key]
        lines.append(f"| {label} | {st['file_count']} | {st['total_bytes']:,} | {st['avg_file_bytes']:,.1f} |")

    if rerun_info is not None:
        lines.extend(
            [
                "",
                "## 3. Bằng Chứng Kiểm Chứng Rerun Idempotency (Run 1 vs Run 2)",
                "",
                f"- **Bronze SHA-256 trước Run 2:** `{rerun_info['bronze_sha256_before']}`",
                f"- **Bronze SHA-256 sau Run 2:** `{rerun_info['bronze_sha256_after']}` (Bất biến: `{rerun_info['bronze_immutable']}`)",
                "",
                "| Bảng | Run 1 Rows | Run 2 Rows | Run 1 SHA-256 Logic | Run 2 SHA-256 Logic | Khớp 100% |",
                "| :--- | :---: | :---: | :--- | :--- | :---: |",
            ]
        )
        for tbl, comp in rerun_info["tables"].items():
            lines.append(
                f"| `{tbl}` | {comp['run1_count']:,} | {comp['run2_count']:,} | "
                f"`{comp['run1_digest'][:16]}...` | `{comp['run2_digest'][:16]}...` | "
                f"**{'PASS' if comp['matched'] else 'FAIL'}** |"
            )

    lines.append("")
    return "\n".join(lines)


def run_rerun_check(
    raw_zip: Path,
    silver_dir: Path,
    gold_dir: Path,
    target_date: str,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Snapshot Run 1 state, execute storage_pipeline.py for Run 2, and compare digests."""
    sha_before = calculate_sha256_file(raw_zip)

    spark = create_spark_session("CitiBike-StationPulse-CP5-QualityGate-Run1", shuffle_partitions=4)
    try:
        run1_state = _snapshot_medallion_state(spark, silver_dir, gold_dir)
    finally:
        spark.stop()

    # Run 2 via fresh subprocess to prove clean end-to-end rerun
    cmd = [
        sys.executable,
        str(PROJECT_ROOT / "src" / "storage_pipeline.py"),
        "--raw-zip",
        str(raw_zip),
        "--silver-dir",
        str(silver_dir),
        "--gold-dir",
        str(gold_dir),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Rerun of storage_pipeline.py failed:\n{proc.stderr}\n{proc.stdout}")

    sha_after = calculate_sha256_file(raw_zip)

    spark = create_spark_session("CitiBike-StationPulse-CP5-QualityGate-Run2", shuffle_partitions=4)
    try:
        run2_state = _snapshot_medallion_state(spark, silver_dir, gold_dir)
        gate_result = evaluate_quality_gates(
            spark,
            raw_zip=raw_zip,
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            target_date=target_date,
        )
    finally:
        spark.stop()

    table_comparisons = {}
    all_tables_match = True
    for tbl, s1 in run1_state.items():
        s2 = run2_state[tbl]
        matched = s1 == s2
        all_tables_match = all_tables_match and matched
        table_comparisons[tbl] = {
            "run1_count": s1["count"],
            "run2_count": s2["count"],
            "run1_digest": s1["digest"],
            "run2_digest": s2["digest"],
            "matched": matched,
        }

    bronze_immutable = sha_before == sha_after
    rerun_passed = bronze_immutable and all_tables_match
    rerun_info = {
        "passed": rerun_passed,
        "bronze_sha256_before": sha_before,
        "bronze_sha256_after": sha_after,
        "bronze_immutable": bronze_immutable,
        "tables": table_comparisons,
        "detail": (
            "Run 1 == Run 2 trên cả 5 bảng Silver/Gold (0 nhân đôi dòng, SHA-256 logic & Bronze bất biến)"
            if rerun_passed
            else "Phát hiện sai lệch giữa Run 1 và Run 2"
        ),
    }
    return gate_result, rerun_info, sha_before


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpoint 5 Quality Gate & Rerun Verifier")
    parser.add_argument("--raw-zip", type=Path, default=None)
    parser.add_argument("--silver-dir", type=Path, default=DEFAULT_SILVER_DIR)
    parser.add_argument("--gold-dir", type=Path, default=DEFAULT_GOLD_DIR)
    parser.add_argument("--date", default="2024-01-15")
    parser.add_argument("--check-rerun", action="store_true", help="Re-run storage_pipeline.py and verify idempotency")
    parser.add_argument("--output-md", type=Path, default=DEFAULT_REPORT_MD)
    args = parser.parse_args()

    configure_windows_spark_env()
    raw_zip = args.raw_zip or resolve_latest_trips_zip()

    if args.check_rerun:
        gate_result, rerun_info, sha_before = run_rerun_check(
            raw_zip=raw_zip,
            silver_dir=args.silver_dir,
            gold_dir=args.gold_dir,
            target_date=args.date,
        )
    else:
        sha_before = calculate_sha256_file(raw_zip)
        rerun_info = None
        spark = create_spark_session("CitiBike-StationPulse-CP5-QualityGate", shuffle_partitions=4)
        try:
            gate_result = evaluate_quality_gates(
                spark,
                raw_zip=raw_zip,
                silver_dir=args.silver_dir,
                gold_dir=args.gold_dir,
                target_date=args.date,
            )
        finally:
            spark.stop()

    report_text = render_quality_report_md(raw_zip, sha_before, gate_result, rerun_info)
    args.output_md.parent.mkdir(parents=True, exist_ok=True)
    args.output_md.write_text(report_text, encoding="utf-8")

    print("=" * 72)
    print("CHECKPOINT 5 QUALITY GATE SUMMARY")
    print("=" * 72)
    for c in gate_result["checks"]:
        print(f"[{c['status']}] {c['gate']} | {c['check']}: {c['detail']}")
    if rerun_info is not None:
        status = "PASS" if rerun_info["passed"] else "FAIL"
        print(f"[{status}] 5. Rerun Gate | Idempotency: {rerun_info['detail']}")
    print(f"[SAVED] Report: {args.output_md}")

    overall_ok = gate_result["all_passed"] and (rerun_info is None or rerun_info["passed"])
    if not overall_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
