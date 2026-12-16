"""Checkpoint 5 Fair Storage Benchmark: CSV vs Parquet vs Partitioned Parquet.

Follows Slide 16-18 Benchmark Protocol:
1. Prepare identical Silver dataset into separate format directories.
2. Warm-up (1 excluded run per format).
3. Alternating repeated runs (>= 3, no .cache()).
4. Verify identical logical query outputs across all formats.
5. Export per-run metrics, median, file count, bytes, saving%, speedup, and explain("formatted").
"""

from __future__ import annotations

import argparse
import csv
import io
import math
import statistics
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import functions as F

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.schemas import SILVER_TRIPS_SCHEMA
from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    measure_data_files,
)

DEFAULT_SILVER_TRIPS_DIR = PROJECT_ROOT / "data" / "silver" / "citibike_trips"
DEFAULT_BENCHMARK_DIR = PROJECT_ROOT / "data" / "benchmark_tmp"
DEFAULT_BENCHMARK_CSV = PROJECT_ROOT / "reports" / "benchmark_cp5.csv"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"

TARGET_FILTER_DATE = "2024-01-15"

FORMAT_SPECS = [
    {
        "format": "csv",
        "subdir": "csv",
        "compression": "none",
        "partition_by": "none",
        "explain_file": "explain_cp5_csv.txt",
        "extensions": (".csv",),
    },
    {
        "format": "parquet",
        "subdir": "parquet",
        "compression": "snappy",
        "partition_by": "none",
        "explain_file": "explain_cp5_parquet.txt",
        "extensions": (".parquet",),
    },
    {
        "format": "parquet_partitioned",
        "subdir": "parquet_partitioned",
        "compression": "snappy",
        "partition_by": "ride_date",
        "explain_file": "explain_cp5_parquet_part.txt",
        "extensions": (".parquet",),
    },
]

CSV_FIELDNAMES = [
    "timestamp",
    "format",
    "compression",
    "partition_by",
    "cache_policy",
    "warmup_runs",
    "measured_runs",
    "file_count",
    "total_bytes",
    "avg_file_bytes",
    "run_times_sec",
    "median_sec",
    "mean_sec",
    "stdev_sec",
    "cv_pct",
    "storage_saving_vs_csv_pct",
    "speedup_vs_csv",
    "result_row_count",
    "result_verified",
]


def prepare_benchmark_datasets(
    spark,
    silver_trips_dir: Path,
    benchmark_dir: Path,
    coalesce_n: int = 2,
) -> dict[str, dict[str, Any]]:
    """Write the exact same Silver dataset out to CSV, Parquet, and Partitioned Parquet."""
    if not silver_trips_dir.exists():
        raise FileNotFoundError(
            f"Silver Parquet directory not found: {silver_trips_dir}. Run src/storage_pipeline.py first."
        )

    silver_df = spark.read.parquet(str(silver_trips_dir))
    silver_count = silver_df.count()
    print(f"[PREPARE] Loaded Silver source: {silver_count:,} rows from {silver_trips_dir}")

    storage_stats: dict[str, dict[str, Any]] = {}
    for spec in FORMAT_SPECS:
        out_dir = benchmark_dir / spec["subdir"]
        out_dir.mkdir(parents=True, exist_ok=True)
        fmt = spec["format"]
        if fmt == "csv":
            (
                silver_df.coalesce(coalesce_n)
                .write.mode("overwrite")
                .option("header", True)
                .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
                .csv(str(out_dir))
            )
        elif fmt == "parquet":
            (
                silver_df.coalesce(coalesce_n)
                .write.mode("overwrite")
                .option("compression", "snappy")
                .parquet(str(out_dir))
            )
        elif fmt == "parquet_partitioned":
            (
                silver_df.repartition("ride_date")
                .write.mode("overwrite")
                .option("compression", "snappy")
                .partitionBy("ride_date")
                .parquet(str(out_dir))
            )

        metrics = measure_data_files(out_dir, extensions=spec["extensions"])
        storage_stats[fmt] = metrics
        print(
            f"[PREPARE] {fmt:20s} -> files={metrics['file_count']:3d}, "
            f"bytes={metrics['total_bytes']:10,d}, avg_file={metrics['avg_file_bytes']:10,.1f} B"
        )

    return storage_stats


def _build_representative_query(spark, fmt: str, data_dir: Path, filter_date: str):
    """Build identical selective + column-pruned query on each format (NO caching)."""
    if fmt == "csv":
        df = (
            spark.read
            .option("header", True)
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(SILVER_TRIPS_SCHEMA)
            .csv(str(data_dir))
        )
    else:
        df = spark.read.parquet(str(data_dir))

    return (
        df.filter(F.col("ride_date") == F.lit(filter_date))
        .select("start_station_id", "member_casual", "duration_sec")
        .groupBy("start_station_id", "member_casual")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.round(F.avg(F.col("duration_sec")), 4).alias("avg_duration_sec"),
        )
        .orderBy("start_station_id", "member_casual")
    )


def _capture_explain_plan(df, dest_path: Path) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="formatted")
    plan_text = buf.getvalue()
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_text(plan_text, encoding="utf-8")
    return plan_text


def _normalize_rows(rows) -> list[tuple[Any, ...]]:
    out = []
    for r in rows:
        out.append(
            (
                r["start_station_id"],
                r["member_casual"],
                int(r["trip_count"]),
                round(float(r["avg_duration_sec"]), 3) if r["avg_duration_sec"] is not None else None,
            )
        )
    return out


def _execute_timed_query(spark, fmt: str, data_dir: Path, filter_date: str) -> tuple[float, list[tuple[Any, ...]]]:
    spark.catalog.clearCache()
    query_df = _build_representative_query(spark, fmt, data_dir, filter_date)
    t0 = time.perf_counter()
    rows = query_df.collect()
    elapsed = time.perf_counter() - t0
    return elapsed, _normalize_rows(rows)


def _extract_scan_signals(plan_text: str) -> dict[str, str]:
    signals = {"ReadSchema": "", "PartitionFilters": "", "PushedFilters": ""}
    for line in plan_text.splitlines():
        stripped = line.strip()
        for key in signals:
            if stripped.startswith(f"{key}:"):
                signals[key] = stripped
    return signals


def run_benchmark(
    silver_trips_dir: Path = DEFAULT_SILVER_TRIPS_DIR,
    benchmark_dir: Path = DEFAULT_BENCHMARK_DIR,
    output_csv: Path = DEFAULT_BENCHMARK_CSV,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    runs: int = 3,
    filter_date: str = TARGET_FILTER_DATE,
) -> list[dict[str, Any]]:
    if runs < 3:
        raise ValueError(f"--runs must be >= 3 per Slide 16-17 protocol (got {runs})")

    configure_windows_spark_env()
    spark = create_spark_session(
        app_name="CitiBike-StationPulse-CP5-Benchmark",
        shuffle_partitions=4,
        enable_aqe=True,
    )

    try:
        storage_stats = prepare_benchmark_datasets(spark, silver_trips_dir, benchmark_dir, coalesce_n=2)

        # Capture Execution Plans
        print("\n[EXPLAIN] Capturing formatted plans (ReadSchema / PartitionFilters / PushedFilters)...")
        for spec in FORMAT_SPECS:
            fmt = spec["format"]
            data_dir = benchmark_dir / spec["subdir"]
            qdf = _build_representative_query(spark, fmt, data_dir, filter_date)
            explain_path = reports_dir / spec["explain_file"]
            plan_text = _capture_explain_plan(qdf, explain_path)
            sigs = _extract_scan_signals(plan_text)
            print(f"  {fmt:20s} -> {explain_path}")
            for k, v in sigs.items():
                if v:
                    print(f"    {v}")

        # Warm-up (1 excluded run per format)
        print("\n[WARM-UP] Running 1 excluded warm-up iteration per format...")
        expected_rows_by_fmt: dict[str, list[tuple[Any, ...]]] = {}
        for spec in FORMAT_SPECS:
            fmt = spec["format"]
            data_dir = benchmark_dir / spec["subdir"]
            w_sec, rows = _execute_timed_query(spark, fmt, data_dir, filter_date)
            expected_rows_by_fmt[fmt] = rows
            print(f"  Warm-up {fmt:20s}: {w_sec:.4f}s (rows={len(rows)})")

        # Verify logical query equivalence across formats
        baseline_rows = expected_rows_by_fmt["csv"]
        for fmt, rows in expected_rows_by_fmt.items():
            if rows != baseline_rows:
                raise AssertionError(
                    f"Result mismatch between csv ({len(baseline_rows)} rows) and {fmt} ({len(rows)} rows)!"
                )
        print(f"[VERIFY] All 3 formats returned identical {len(baseline_rows)} aggregated rows for {filter_date}.")

        # Alternating measured runs
        formats = [s["format"] for s in FORMAT_SPECS]
        times_by_fmt: dict[str, list[float]] = {fmt: [] for fmt in formats}
        print(f"\n[MEASURE] Running {runs} alternating rounds (no .cache())...")
        for r_idx in range(runs):
            rotated = formats[r_idx % len(formats) :] + formats[: r_idx % len(formats)]
            print(f"  Round {r_idx + 1}/{runs} order: {' -> '.join(rotated)}")
            for fmt in rotated:
                subdir = next(s["subdir"] for s in FORMAT_SPECS if s["format"] == fmt)
                elapsed, rows = _execute_timed_query(spark, fmt, benchmark_dir / subdir, filter_date)
                if rows != baseline_rows:
                    raise AssertionError(f"Non-deterministic result on {fmt} run {r_idx + 1}")
                times_by_fmt[fmt].append(round(elapsed, 4))
                print(f"    {fmt:20s}: {elapsed:.4f}s")

        csv_bytes = storage_stats["csv"]["total_bytes"]
        csv_median = statistics.median(times_by_fmt["csv"])
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

        rows_out: list[dict[str, Any]] = []
        print("\n[SUMMARY]")
        for spec in FORMAT_SPECS:
            fmt = spec["format"]
            run_list = times_by_fmt[fmt]
            med = round(statistics.median(run_list), 4)
            mean_v = round(statistics.mean(run_list), 4)
            stdev_v = round(statistics.stdev(run_list), 4) if len(run_list) > 1 else 0.0
            cv_pct = round((stdev_v / mean_v) * 100.0, 2) if mean_v > 0 else 0.0

            st = storage_stats[fmt]
            saving_pct = round(((csv_bytes - st["total_bytes"]) / csv_bytes) * 100.0, 2) if csv_bytes > 0 else 0.0
            speedup = round(csv_median / med, 2) if med > 0 else math.nan

            row = {
                "timestamp": ts,
                "format": fmt,
                "compression": spec["compression"],
                "partition_by": spec["partition_by"],
                "cache_policy": "no_cache",
                "warmup_runs": 1,
                "measured_runs": runs,
                "file_count": st["file_count"],
                "total_bytes": st["total_bytes"],
                "avg_file_bytes": st["avg_file_bytes"],
                "run_times_sec": str(run_list),
                "median_sec": med,
                "mean_sec": mean_v,
                "stdev_sec": stdev_v,
                "cv_pct": cv_pct,
                "storage_saving_vs_csv_pct": saving_pct,
                "speedup_vs_csv": speedup,
                "result_row_count": len(baseline_rows),
                "result_verified": "PASS",
            }
            rows_out.append(row)
            print(
                f"  {fmt:20s} | files={st['file_count']:2d} | bytes={st['total_bytes']:9,d} | "
                f"median={med:.4f}s (CV={cv_pct:.2f}%) | saving={saving_pct:+.2f}% | speedup={speedup:.2f}x"
            )

        output_csv.parent.mkdir(parents=True, exist_ok=True)
        with output_csv.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=CSV_FIELDNAMES)
            writer.writeheader()
            writer.writerows(rows_out)
        print(f"\n[SAVED] Benchmark CSV: {output_csv}")
        return rows_out
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpoint 5 Fair Storage Benchmark (CSV vs Parquet)")
    parser.add_argument("--silver-dir", type=Path, default=DEFAULT_SILVER_TRIPS_DIR)
    parser.add_argument("--benchmark-dir", type=Path, default=DEFAULT_BENCHMARK_DIR)
    parser.add_argument("--output", type=Path, default=DEFAULT_BENCHMARK_CSV)
    parser.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    parser.add_argument("--runs", type=int, default=3, help="Measured alternating runs per format (>= 3)")
    parser.add_argument("--date", default=TARGET_FILTER_DATE, help="Filter date YYYY-MM-DD")
    args = parser.parse_args()

    if args.runs < 3:
        parser.error("--runs must be >= 3")

    run_benchmark(
        silver_trips_dir=args.silver_dir,
        benchmark_dir=args.benchmark_dir,
        output_csv=args.output,
        reports_dir=args.reports_dir,
        runs=args.runs,
        filter_date=args.date,
    )


if __name__ == "__main__":
    main()
