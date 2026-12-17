"""Checkpoint 5 Medallion Storage Pipeline: Bronze (ZIP) -> Silver (Parquet) -> Gold (Parquet).

Preserves immutable Bronze snapshots under data/raw/ and overwrites owned
Silver and Gold Parquet directories deterministically for idempotent reruns.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.schemas import STATIONS_SCHEMA, TRIPS_SCHEMA
from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    extract_zip_csv,
    measure_data_files,
    resolve_latest_trips_zip,
)

DEFAULT_SILVER_DIR = PROJECT_ROOT / "data" / "silver"
DEFAULT_GOLD_DIR = PROJECT_ROOT / "data" / "gold"
DEFAULT_STATIONS_PATH = PROJECT_ROOT / "data" / "dim_stations" / "station_dimension.csv"


def read_raw_trips(spark, csv_path: Path) -> DataFrame:
    """Read raw trip CSV using the strict Bronze TRIPS_SCHEMA."""
    return (
        spark.read
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(TRIPS_SCHEMA)
        .csv(str(csv_path))
    )


def read_stations_dim(spark, stations_path: Path) -> DataFrame:
    """Read and validate station dimension table (unique non-null station_id)."""
    if not stations_path.is_file():
        raise FileNotFoundError(f"Station dimension CSV not found: {stations_path}")

    stations = (
        spark.read
        .option("header", True)
        .schema(STATIONS_SCHEMA)
        .csv(str(stations_path))
    )

    null_ids = stations.filter(F.col("station_id").isNull()).count()
    total_rows = stations.count()
    distinct_ids = stations.select("station_id").distinct().count()
    if null_ids > 0 or total_rows != distinct_ids:
        raise ValueError(
            f"Station dimension failed key validation: null_ids={null_ids}, "
            f"total={total_rows}, distinct={distinct_ids}"
        )
    return stations


def split_silver_trips(raw_trips: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Classify Bronze trip records into clean Silver accepted vs rejected records.

    Guarantees: count(raw_trips) == count(silver_accepted) + count(silver_rejected).
    """
    dedupe_window = Window.partitionBy("ride_id").orderBy(
        F.col("started_at").asc_nulls_last(),
        F.col("ended_at").asc_nulls_last(),
        F.col("start_station_id").asc_nulls_last(),
        F.col("end_station_id").asc_nulls_last(),
    )

    annotated = (
        raw_trips
        .withColumn("_row_num", F.row_number().over(dedupe_window))
        .withColumn(
            "duration_sec",
            (F.unix_timestamp(F.col("ended_at")) - F.unix_timestamp(F.col("started_at"))).cast("long"),
        )
        .withColumn(
            "reject_reason",
            F.when(F.col("ride_id").isNull(), F.lit("null_ride_id"))
            .when(F.col("_row_num") > 1, F.lit("duplicate_ride_id"))
            .when(F.col("started_at").isNull() | F.col("ended_at").isNull(), F.lit("invalid_timestamp"))
            .when(F.col("ended_at") <= F.col("started_at"), F.lit("non_positive_duration"))
            .when(
                F.col("start_station_id").isNotNull()
                & F.col("end_station_id").isNotNull()
                & (F.col("start_station_id") == F.col("end_station_id"))
                & (F.col("duration_sec") < 60),
                F.lit("same_station_under_1min"),
            )
            .otherwise(F.lit(None).cast("string")),
        )
    )

    silver_accepted = (
        annotated
        .filter(F.col("reject_reason").isNull())
        .withColumn("ride_date", F.to_date(F.col("started_at")))
        .withColumn("ride_hour", F.hour(F.col("started_at")).cast("int"))
        .withColumn(
            "day_type",
            F.when(F.dayofweek(F.col("started_at")).isin(1, 7), F.lit("weekend")).otherwise(F.lit("weekday")),
        )
        .withColumn("duration_min", F.round(F.col("duration_sec") / F.lit(60.0), 4))
        .select(
            "ride_id",
            "rideable_type",
            "started_at",
            "ended_at",
            "ride_date",
            "ride_hour",
            "day_type",
            "duration_sec",
            "duration_min",
            "start_station_id",
            "start_station_name",
            "end_station_id",
            "end_station_name",
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng",
            "member_casual",
        )
    )

    silver_rejected = (
        annotated
        .filter(F.col("reject_reason").isNotNull())
        .select(
            "ride_id",
            "rideable_type",
            "started_at",
            "ended_at",
            "start_station_id",
            "end_station_id",
            "member_casual",
            "duration_sec",
            "reject_reason",
        )
    )

    return silver_accepted, silver_rejected


def _add_station_dim_and_day_type(
    flow_df: DataFrame, stations_dim: DataFrame, use_broadcast: bool = True
) -> DataFrame:
    """Enrich station flow keys with station attributes and day_type without changing grain."""
    dim_cols = stations_dim.select("station_id", "station_name", "lat", "lng", "capacity")
    dim_ref = F.broadcast(dim_cols) if use_broadcast else dim_cols
    return (
        flow_df
        .join(dim_ref, on="station_id", how="left")
        .withColumn(
            "day_type",
            F.when(F.dayofweek(F.col("ride_date")).isin(1, 7), F.lit("weekend")).otherwise(F.lit("weekday")),
        )
    )


def build_gold_tables(
    silver_trips: DataFrame, stations_dim: DataFrame, use_broadcast: bool = True
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Build 3 Gold business tables from clean Silver trips with explicit grains.

    1. gold_hourly_station_flow: Grain (station_id, ride_date, ride_hour)
    2. gold_daily_station_flow:  Grain (station_id, ride_date)
    3. gold_member_usage:        Grain (member_casual, day_type)
    """
    # 1. Hourly station flow
    hourly_dep = (
        silver_trips
        .filter(F.col("start_station_id").isNotNull())
        .groupBy(
            F.col("start_station_id").alias("station_id"),
            F.col("ride_date"),
            F.col("ride_hour"),
        )
        .agg(
            F.count(F.lit(1)).alias("departures"),
            F.round(F.avg(F.col("duration_sec")), 2).alias("avg_duration_sec"),
        )
    )

    hourly_arr = (
        silver_trips
        .filter(F.col("end_station_id").isNotNull())
        .groupBy(
            F.col("end_station_id").alias("station_id"),
            F.to_date(F.col("ended_at")).alias("ride_date"),
            F.hour(F.col("ended_at")).cast("int").alias("ride_hour"),
        )
        .agg(F.count(F.lit(1)).alias("arrivals"))
    )

    hourly_joined = (
        hourly_dep.alias("d")
        .join(
            hourly_arr.alias("a"),
            on=["station_id", "ride_date", "ride_hour"],
            how="full_outer",
        )
        .select(
            F.col("station_id"),
            F.col("ride_date"),
            F.col("ride_hour"),
            F.coalesce(F.col("departures"), F.lit(0).cast("long")).alias("departures"),
            F.coalesce(F.col("arrivals"), F.lit(0).cast("long")).alias("arrivals"),
            F.col("avg_duration_sec"),
        )
        .withColumn("net_flow", (F.col("arrivals") - F.col("departures")).cast("long"))
    )

    gold_hourly = (
        _add_station_dim_and_day_type(hourly_joined, stations_dim, use_broadcast=use_broadcast)
        .select(
            "station_id",
            "station_name",
            "lat",
            "lng",
            "capacity",
            "ride_date",
            "ride_hour",
            "day_type",
            "departures",
            "arrivals",
            "net_flow",
            "avg_duration_sec",
        )
        .orderBy("ride_date", "ride_hour", "station_id")
    )

    # 2. Daily station flow
    daily_dep = (
        silver_trips
        .filter(F.col("start_station_id").isNotNull())
        .groupBy(
            F.col("start_station_id").alias("station_id"),
            F.col("ride_date"),
        )
        .agg(F.count(F.lit(1)).alias("departures"))
    )

    daily_arr = (
        silver_trips
        .filter(F.col("end_station_id").isNotNull())
        .groupBy(
            F.col("end_station_id").alias("station_id"),
            F.to_date(F.col("ended_at")).alias("ride_date"),
        )
        .agg(F.count(F.lit(1)).alias("arrivals"))
    )

    daily_joined = (
        daily_dep.alias("d")
        .join(daily_arr.alias("a"), on=["station_id", "ride_date"], how="full_outer")
        .select(
            F.col("station_id"),
            F.col("ride_date"),
            F.coalesce(F.col("departures"), F.lit(0).cast("long")).alias("departures"),
            F.coalesce(F.col("arrivals"), F.lit(0).cast("long")).alias("arrivals"),
        )
        .withColumn("net_flow", (F.col("arrivals") - F.col("departures")).cast("long"))
    )

    gold_daily = (
        _add_station_dim_and_day_type(daily_joined, stations_dim, use_broadcast=use_broadcast)
        .select(
            "station_id",
            "station_name",
            "lat",
            "lng",
            "capacity",
            "ride_date",
            "day_type",
            "departures",
            "arrivals",
            "net_flow",
        )
        .orderBy("ride_date", "station_id")
    )

    # 3. Member usage by rider tier and day type
    total_window = Window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    gold_member = (
        silver_trips
        .withColumn("member_casual_clean", F.coalesce(F.col("member_casual"), F.lit("unknown")))
        .groupBy(F.col("member_casual_clean").alias("member_casual"), F.col("day_type"))
        .agg(
            F.count(F.lit(1)).alias("total_trips"),
            F.sum(F.col("duration_sec")).cast("long").alias("total_duration_sec"),
            F.round(F.avg(F.col("duration_sec")), 2).alias("avg_duration_sec"),
        )
        .withColumn(
            "pct_of_total_trips",
            F.round((F.col("total_trips") * F.lit(100.0)) / F.sum("total_trips").over(total_window), 2),
        )
        .select(
            "member_casual",
            "day_type",
            "total_trips",
            "pct_of_total_trips",
            "avg_duration_sec",
            "total_duration_sec",
        )
        .orderBy("member_casual", "day_type")
    )

    return gold_hourly, gold_daily, gold_member


def _write_parquet(
    df: DataFrame,
    target_dir: Path,
    coalesce_n: int | None = None,
    partition_cols: list[str] | None = None,
) -> dict[str, int | float]:
    """Overwrite an owned Parquet output directory cleanly with Snappy compression."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    writer_df = df
    if partition_cols:
        writer_df = writer_df.repartition(*partition_cols)
        writer = writer_df.write.mode("overwrite").option("compression", "snappy").partitionBy(*partition_cols)
    else:
        if coalesce_n is not None and coalesce_n > 0:
            writer_df = writer_df.coalesce(coalesce_n)
        writer = writer_df.write.mode("overwrite").option("compression", "snappy")

    writer.parquet(str(target_dir))
    return measure_data_files(target_dir, extensions=(".parquet",))


def _print_table_evidence(spark, name: str, path: Path, stats: dict[str, int | float]) -> int:
    """Read back written Parquet to print schema, count, sample rows, and file metrics."""
    df = spark.read.parquet(str(path))
    row_count = df.count()
    print(f"\n--- [{name}] ---")
    print(
        f"Path: {path} | Rows: {row_count:,} | Files: {stats['file_count']} | "
        f"Bytes: {stats['total_bytes']:,} | Avg file bytes: {stats['avg_file_bytes']:,.1f}"
    )
    df.printSchema()
    df.show(5, truncate=False)
    return row_count


def run_storage_pipeline(
    raw_zip: Path | None = None,
    stations_csv: Path = DEFAULT_STATIONS_PATH,
    silver_dir: Path = DEFAULT_SILVER_DIR,
    gold_dir: Path = DEFAULT_GOLD_DIR,
    partition_by_date: bool = False,
    coalesce_silver: int = 2,
    shuffle_partitions: int = 4,
    use_broadcast: bool = True,
    use_cache: bool = True,
) -> dict[str, object]:
    """Execute the full Bronze -> Silver -> Gold Parquet pipeline."""
    configure_windows_spark_env()
    zip_path = raw_zip or resolve_latest_trips_zip()
    spark = create_spark_session(
        app_name="CitiBike-StationPulse-CP5-Storage",
        shuffle_partitions=shuffle_partitions,
    )

    temp_dir = None
    silver_cached = None
    persisted_silver_cached = None
    try:
        temp_dir, csv_path = extract_zip_csv(zip_path)
        print(f"[BRONZE] Source ZIP (immutable): {zip_path} ({zip_path.stat().st_size:,} bytes)")

        raw_df = read_raw_trips(spark, csv_path)
        stations_df = read_stations_dim(spark, stations_csv)

        raw_count = raw_df.count()
        silver_accepted, silver_rejected = split_silver_trips(raw_df)
        silver_source = silver_accepted.cache() if use_cache else silver_accepted
        if use_cache:
            silver_cached = silver_source

        silver_trips_dir = silver_dir / "citibike_trips"
        silver_rejected_dir = silver_dir / "citibike_trips_rejected"

        silver_stats = _write_parquet(
            silver_source,
            silver_trips_dir,
            coalesce_n=None if partition_by_date else coalesce_silver,
            partition_cols=["ride_date"] if partition_by_date else None,
        )
        rejected_stats = _write_parquet(silver_rejected, silver_rejected_dir, coalesce_n=1)

        # Read back persisted Silver Parquet so Gold builds directly from Silver storage
        persisted_silver = spark.read.parquet(str(silver_trips_dir))
        if use_cache:
            persisted_silver = persisted_silver.cache()
            persisted_silver_cached = persisted_silver

        gold_hourly, gold_daily, gold_member = build_gold_tables(
            persisted_silver, stations_df, use_broadcast=use_broadcast
        )

        gold_hourly_dir = gold_dir / "gold_hourly_station_flow"
        gold_daily_dir = gold_dir / "gold_daily_station_flow"
        gold_member_dir = gold_dir / "gold_member_usage"

        hourly_stats = _write_parquet(gold_hourly, gold_hourly_dir, coalesce_n=2)
        daily_stats = _write_parquet(gold_daily, gold_daily_dir, coalesce_n=1)
        member_stats = _write_parquet(gold_member, gold_member_dir, coalesce_n=1)

        accepted_count = _print_table_evidence(spark, "SILVER: citibike_trips", silver_trips_dir, silver_stats)
        rejected_count = _print_table_evidence(
            spark, "SILVER: citibike_trips_rejected", silver_rejected_dir, rejected_stats
        )
        reject_breakdown_rows = (
            spark.read.parquet(str(silver_rejected_dir))
            .groupBy("reject_reason")
            .count()
            .orderBy("reject_reason")
        )
        print("[SILVER REJECT BREAKDOWN]")
        reject_breakdown_rows.show(truncate=False)
        reject_breakdown = {r["reject_reason"]: int(r["count"]) for r in reject_breakdown_rows.collect()}

        hourly_count = _print_table_evidence(spark, "GOLD: gold_hourly_station_flow", gold_hourly_dir, hourly_stats)
        daily_count = _print_table_evidence(spark, "GOLD: gold_daily_station_flow", gold_daily_dir, daily_stats)
        member_count = _print_table_evidence(spark, "GOLD: gold_member_usage", gold_member_dir, member_stats)

        if raw_count != accepted_count + rejected_count:
            raise AssertionError(
                f"Reconciliation mismatch: raw={raw_count}, accepted={accepted_count}, rejected={rejected_count}"
            )

        print(
            f"\n[RECONCILIATION OK] Bronze ({raw_count:,}) == Silver Accepted ({accepted_count:,}) + "
            f"Silver Rejected ({rejected_count:,})"
        )

        return {
            "raw_zip": str(zip_path),
            "raw_count": raw_count,
            "silver_accepted_count": accepted_count,
            "silver_rejected_count": rejected_count,
            "reject_breakdown": reject_breakdown,
            "gold_hourly_count": hourly_count,
            "gold_daily_count": daily_count,
            "gold_member_count": member_count,
            "silver_bytes": int(silver_stats["total_bytes"]),
            "rejected_bytes": int(rejected_stats["total_bytes"]),
            "gold_bytes": int(hourly_stats["total_bytes"] + daily_stats["total_bytes"] + member_stats["total_bytes"]),
            "partition_by_date": partition_by_date,
        }
    finally:
        if persisted_silver_cached is not None:
            persisted_silver_cached.unpersist()
        if silver_cached is not None:
            silver_cached.unpersist()
        if temp_dir is not None:
            temp_dir.cleanup()
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpoint 5 Storage Pipeline: Bronze -> Silver -> Gold")
    parser.add_argument("--raw-zip", type=Path, default=None, help="Optional explicit path to raw ZIP snapshot")
    parser.add_argument("--stations-csv", type=Path, default=DEFAULT_STATIONS_PATH)
    parser.add_argument("--silver-dir", type=Path, default=DEFAULT_SILVER_DIR)
    parser.add_argument("--gold-dir", type=Path, default=DEFAULT_GOLD_DIR)
    parser.add_argument(
        "--partition-by-date",
        action="store_true",
        help="Partition Silver Parquet by ride_date (default: unpartitioned to avoid small files)",
    )
    parser.add_argument("--coalesce", type=int, default=2, help="Number of Silver Parquet files when unpartitioned")
    parser.add_argument("--partitions", type=int, default=4, help="Spark shuffle partitions")
    args = parser.parse_args()

    if args.coalesce < 1 or args.partitions < 1:
        parser.error("--coalesce and --partitions must be >= 1")

    run_storage_pipeline(
        raw_zip=args.raw_zip,
        stations_csv=args.stations_csv,
        silver_dir=args.silver_dir,
        gold_dir=args.gold_dir,
        partition_by_date=args.partition_by_date,
        coalesce_silver=args.coalesce,
        shuffle_partitions=args.partitions,
    )


if __name__ == "__main__":
    main()
