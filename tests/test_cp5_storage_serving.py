"""Unit and integration tests for Checkpoint 5 Storage, Serving, Quality Gate & Rerun."""

from __future__ import annotations

import zipfile
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src.benchmark_cp5 import run_benchmark
from src.common.schemas import STATIONS_SCHEMA, TRIPS_SCHEMA
from src.common.spark_runtime import create_spark_session
from src.quality_gate_cp5 import _snapshot_medallion_state, evaluate_quality_gates
from src.serving_query import execute_serving_queries
from src.storage_pipeline import build_gold_tables, run_storage_pipeline, split_silver_trips


@pytest.fixture(scope="function")
def spark_session():
    spark = create_spark_session("StationPulse-CP5-Tests", shuffle_partitions=2)
    yield spark
    spark.stop()


def _write_synthetic_inputs(base_dir: Path) -> tuple[Path, Path]:
    raw_zip = base_dir / "JC-202401-citibike-tripdata.csv.zip"
    stations_csv = base_dir / "station_dimension.csv"

    # 8 raw rows:
    # - 1 null ride_id -> rejected (null_ride_id)
    # - 1 duplicate ride_id R001 -> rejected (duplicate_ride_id)
    # - 1 non-positive duration -> rejected (non_positive_duration)
    # - 1 same-station <60s -> rejected (same_station_under_1min)
    # - 4 valid trips (including 1 null end_station_id, 1 cross-day trip 2024-01-15 -> 2024-01-16)
    csv_content = "\n".join(
        [
            "ride_id,rideable_type,started_at,ended_at,start_station_name,start_station_id,end_station_name,end_station_id,start_lat,start_lng,end_lat,end_lng,member_casual",
            "R001,classic_bike,2024-01-15 08:00:00,2024-01-15 08:10:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
            "R001,classic_bike,2024-01-15 08:05:00,2024-01-15 08:15:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
            ",electric_bike,2024-01-15 09:00:00,2024-01-15 09:05:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,casual",
            "R002,classic_bike,2024-01-15 10:00:00,2024-01-15 10:00:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
            "R003,electric_bike,2024-01-15 10:30:00,2024-01-15 10:30:30,Alpha,ST1,Alpha,ST1,40.71,-74.03,40.71,-74.03,member",
            "R004,classic_bike,2024-01-15 11:00:00,2024-01-15 11:20:00,Beta,ST2,Alpha,ST1,40.72,-74.04,40.71,-74.03,casual",
            "R005,electric_bike,2024-01-15 11:10:00,2024-01-15 11:15:00,Alpha,ST1,,,40.71,-74.03,,,member",
            "R006,classic_bike,2024-01-15 23:55:00,2024-01-16 00:05:00,Beta,ST2,Alpha,ST1,40.72,-74.04,40.71,-74.03,member",
        ]
    )
    with zipfile.ZipFile(raw_zip, "w") as zf:
        zf.writestr("JC-202401-citibike-tripdata.csv", csv_content)

    stations_csv.write_text(
        "\n".join(
            [
                "station_id,station_name,lat,lng,capacity",
                "ST1,Alpha,40.71,-74.03,20",
                "ST2,Beta,40.72,-74.04,25",
            ]
        ),
        encoding="utf-8",
    )
    return raw_zip, stations_csv


def test_silver_split_and_rejection_reconciliation(spark_session, tmp_path: Path):
    raw_zip, _ = _write_synthetic_inputs(tmp_path)
    with zipfile.ZipFile(raw_zip) as zf:
        csv_path = tmp_path / "extracted.csv"
        csv_path.write_bytes(zf.read("JC-202401-citibike-tripdata.csv"))

    raw_df = (
        spark_session.read.option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(TRIPS_SCHEMA)
        .csv(str(csv_path))
    )
    accepted, rejected = split_silver_trips(raw_df)

    assert raw_df.count() == 8
    assert accepted.count() == 4
    assert rejected.count() == 4

    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    assert reasons == {
        "null_ride_id": 1,
        "duplicate_ride_id": 1,
        "non_positive_duration": 1,
        "same_station_under_1min": 1,
    }


def test_gold_grain_no_double_count_and_serving(spark_session, tmp_path: Path):
    raw_zip, stations_csv = _write_synthetic_inputs(tmp_path)
    with zipfile.ZipFile(raw_zip) as zf:
        csv_path = tmp_path / "extracted.csv"
        csv_path.write_bytes(zf.read("JC-202401-citibike-tripdata.csv"))

    raw_df = (
        spark_session.read.option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(TRIPS_SCHEMA)
        .csv(str(csv_path))
    )
    stations_df = spark_session.read.option("header", True).schema(STATIONS_SCHEMA).csv(str(stations_csv))
    silver, _ = split_silver_trips(raw_df)
    hourly, daily, member = build_gold_tables(silver, stations_df)

    # Grain uniqueness
    assert hourly.count() == hourly.select("station_id", "ride_date", "ride_hour").distinct().count()
    assert daily.count() == daily.select("station_id", "ride_date").distinct().count()
    assert member.count() == member.select("member_casual", "day_type").distinct().count()

    # Reconciliation: 4 valid trips (all 4 have start_station_id; 3 have end_station_id)
    assert member.agg(F.sum("total_trips")).collect()[0][0] == 4
    assert daily.agg(F.sum("departures")).collect()[0][0] == 4
    assert daily.agg(F.sum("arrivals")).collect()[0][0] == 3
    assert daily.agg(F.sum("net_flow")).collect()[0][0] == -1

    # Write Gold and query via Serving SQL
    gold_dir = tmp_path / "gold"
    hourly.write.mode("overwrite").parquet(str(gold_dir / "gold_hourly_station_flow"))
    daily.write.mode("overwrite").parquet(str(gold_dir / "gold_daily_station_flow"))
    member.write.mode("overwrite").parquet(str(gold_dir / "gold_member_usage"))

    serving = execute_serving_queries(spark_session, gold_dir=gold_dir, target_date="2024-01-15", top_n=5)
    deficit = serving["queries"]["deficit_stations"]["rows"]
    # On 2024-01-15: ST2 has 2 departures, 1 arrival -> net_flow -1; ST1 has 2 departures, 1 arrival -> net_flow -1
    assert len(deficit) == 2
    assert sum(r["departures"] for r in deficit) == 4
    assert sum(r["arrivals"] for r in deficit) == 2


def test_end_to_end_pipeline_quality_gate_and_rerun_idempotency(tmp_path: Path):
    raw_zip, stations_csv = _write_synthetic_inputs(tmp_path)
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    summary_1 = run_storage_pipeline(
        raw_zip=raw_zip,
        stations_csv=stations_csv,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        coalesce_silver=1,
        shuffle_partitions=2,
    )
    assert summary_1["raw_count"] == 8
    assert summary_1["silver_accepted_count"] == 4
    assert summary_1["silver_rejected_count"] == 4

    spark = create_spark_session("CP5-Test-Rerun-1", shuffle_partitions=2)
    try:
        state_1 = _snapshot_medallion_state(spark, silver_dir, gold_dir)
    finally:
        spark.stop()

    # Rerun on the exact same snapshot
    run_storage_pipeline(
        raw_zip=raw_zip,
        stations_csv=stations_csv,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        coalesce_silver=1,
        shuffle_partitions=2,
    )

    spark = create_spark_session("CP5-Test-Rerun-2", shuffle_partitions=2)
    try:
        state_2 = _snapshot_medallion_state(spark, silver_dir, gold_dir)
        gate_res = evaluate_quality_gates(
            spark,
            raw_zip=raw_zip,
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            target_date="2024-01-15",
        )
    finally:
        spark.stop()

    assert state_1 == state_2
    assert gate_res["all_passed"] is True


def test_benchmark_cp5_fair_protocol_and_validation(tmp_path: Path):
    raw_zip, stations_csv = _write_synthetic_inputs(tmp_path)
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    run_storage_pipeline(
        raw_zip=raw_zip,
        stations_csv=stations_csv,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        coalesce_silver=1,
        shuffle_partitions=2,
    )

    with pytest.raises(ValueError, match=">= 3"):
        run_benchmark(
            silver_trips_dir=silver_dir / "citibike_trips",
            benchmark_dir=tmp_path / "bench_tmp",
            output_csv=tmp_path / "bad.csv",
            reports_dir=tmp_path / "reports",
            runs=2,
        )

    bench_csv = tmp_path / "benchmark_cp5.csv"
    reports_dir = tmp_path / "reports"
    rows = run_benchmark(
        silver_trips_dir=silver_dir / "citibike_trips",
        benchmark_dir=tmp_path / "bench_tmp",
        output_csv=bench_csv,
        reports_dir=reports_dir,
        runs=3,
        filter_date="2024-01-15",
    )

    assert len(rows) == 3
    assert {r["format"] for r in rows} == {"csv", "parquet", "parquet_partitioned"}
    assert all(r["result_verified"] == "PASS" for r in rows)
    assert bench_csv.exists()
    assert (reports_dir / "explain_cp5_csv.txt").exists()
    assert (reports_dir / "explain_cp5_parquet.txt").exists()
    assert (reports_dir / "explain_cp5_parquet_part.txt").exists()
