"""Checkpoint 6 Unified End-to-End Pipeline Runner (One-Command Entrypoint).

Orchestrates the complete Batch Medallion pipeline:
  preflight -> [optional ingest] -> verify Bronze -> Silver (staging)
  -> Gold (staging) -> Quality Gate -> atomic publish -> Spark SQL Serving -> Run Log

Guarantees:
- Configuration-driven execution with CLI overrides (never mutates raw Bronze).
- Stage-before-publish isolation: faults or quality gate failures NEVER overwrite
  or corrupt previously published Silver/Gold outputs.
- Minimum structured logging & monitoring (run_id, UTC timestamp, git commit,
  snapshot metrics, per-stage duration, reject count, freshness, sanitized errors).
- Explicit exit codes: 0 on success, non-zero on failure.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import zipfile
from pathlib import Path
from typing import Any

from pyspark.sql import functions as F

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.config import PipelineConfig
from src.common.hashing import calculate_sha256_file
from src.common.run_logging import RunLogger, new_run_id
from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    extract_zip_csv,
    measure_data_files,
    resolve_latest_trips_zip,
)
from src.ingest_trips import run_ingestion
from src.quality_gate_cp5 import evaluate_quality_gates
from src.serving_query import execute_serving_queries, render_serving_markdown
from src.storage_pipeline import (
    _write_parquet,
    build_gold_tables,
    read_raw_trips,
    read_stations_dim,
    split_silver_trips,
)


def _promote_directory(staged_dir: Path, target_dir: Path) -> None:
    """Safely swap a validated staging directory into target_dir with rollback on error."""
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    backup_dir = target_dir.parent / f".backup_{target_dir.name}_{new_run_id('bak')}"
    had_existing = target_dir.exists()
    if had_existing:
        if backup_dir.exists():
            shutil.rmtree(backup_dir)
        os.replace(target_dir, backup_dir)
    try:
        os.replace(staged_dir, target_dir)
    except Exception:
        if had_existing and backup_dir.exists() and not target_dir.exists():
            os.replace(backup_dir, target_dir)
        raise
    else:
        if backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def _validate_manifest_if_present(zip_path: Path) -> dict[str, Any]:
    """Validate sibling manifest.json checksum and size if present alongside Bronze ZIP."""
    manifest_path = zip_path.parent / "manifest.json"
    actual_bytes = zip_path.stat().st_size
    actual_sha256 = calculate_sha256_file(zip_path)
    info: dict[str, Any] = {
        "zip_path": str(zip_path),
        "bytes": actual_bytes,
        "sha256": actual_sha256,
        "manifest_present": manifest_path.is_file(),
        "snapshot": zip_path.name.split("-citibike-")[0] if "-citibike-" in zip_path.name else zip_path.stem,
    }
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("bytes") != actual_bytes:
            raise ValueError(
                f"Manifest bytes mismatch for {zip_path.name}: manifest={manifest.get('bytes')} vs actual={actual_bytes}"
            )
        if manifest.get("sha256") != actual_sha256:
            raise ValueError(
                f"Manifest SHA-256 mismatch for {zip_path.name}: manifest={manifest.get('sha256')} vs actual={actual_sha256}"
            )
        info["manifest_run_id"] = manifest.get("run_id")
        info["source_snapshot"] = manifest.get("source_snapshot")
    return info


def run_e2e_pipeline(
    config_path: Path | str | None = None,
    input_zip: Path | None = None,
    stations_csv: Path | None = None,
    output_dir: Path | None = None,
    silver_dir: Path | None = None,
    gold_dir: Path | None = None,
    log_dir: Path | None = None,
    serving_output_md: Path | None = None,
    target_date: str | None = None,
    all_dates: bool = False,
    top_n: int | None = None,
    env_name: str | None = None,
    mode: str | None = None,
    shuffle_partitions: int | None = None,
    coalesce_silver: int | None = None,
    use_broadcast: bool | None = None,
    use_cache: bool | None = None,
    ingest: bool = False,
    dry_run: bool = False,
    log_stem: str | None = None,
) -> dict[str, Any]:
    """Execute the full StationPulse E2E batch pipeline with stage-then-publish safety."""
    configure_windows_spark_env()
    run_logger = RunLogger()
    current_stage = "preflight"
    staging_root: Path | None = None
    resolved_log_dir = log_dir or (PROJECT_ROOT / "logs" / "runs")

    try:
        # ------------------------------------------------------------------
        # Stage 1: Preflight & Config Validation
        # ------------------------------------------------------------------
        t_stage = time.perf_counter()
        cfg = PipelineConfig.load(config_path=config_path)
        if env_name is not None:
            cfg.pipeline.env = env_name
        if mode is not None:
            cfg.pipeline.mode = mode
        if shuffle_partitions is not None:
            cfg.pipeline.shuffle_partitions = shuffle_partitions
        if coalesce_silver is not None:
            cfg.pipeline.coalesce_silver = coalesce_silver
        if use_broadcast is not None:
            cfg.pipeline.use_broadcast = use_broadcast
        if use_cache is not None:
            cfg.pipeline.use_cache = use_cache
        if target_date is None:
            target_date = cfg.pipeline.serving_default_date
        if top_n is None:
            top_n = cfg.pipeline.serving_top_n
        cfg.validate()

        run_logger.mode = cfg.pipeline.mode
        run_logger.env = cfg.pipeline.env

        resolved_stations = stations_csv or cfg.stations_csv
        if not resolved_stations.is_absolute():
            resolved_stations = (PROJECT_ROOT / resolved_stations).resolve() if not resolved_stations.exists() else resolved_stations

        if output_dir is not None:
            resolved_silver = output_dir / "silver"
            resolved_gold = output_dir / "gold"
            if log_dir is None:
                resolved_log_dir = output_dir / "logs"
        else:
            resolved_silver = silver_dir or cfg.silver_root
            resolved_gold = gold_dir or cfg.gold_root
            if log_dir is None:
                resolved_log_dir = cfg.logs_root / "runs"

        run_logger.config_info = {
            "config_path": str(config_path or "default/config"),
            "mode": cfg.pipeline.mode,
            "env": cfg.pipeline.env,
            "shuffle_partitions": cfg.pipeline.shuffle_partitions,
            "coalesce_silver": cfg.pipeline.coalesce_silver,
            "use_broadcast": cfg.pipeline.use_broadcast,
            "use_cache": cfg.pipeline.use_cache,
            "target_date": target_date,
            "all_dates": all_dates,
            "top_n": top_n,
            "silver_dir": str(resolved_silver),
            "gold_dir": str(resolved_gold),
        }

        if not resolved_stations.is_file():
            raise FileNotFoundError(f"Station dimension CSV not found: {resolved_stations}")

        run_logger.record_stage(
            "preflight",
            "SUCCESS",
            time.perf_counter() - t_stage,
            {"stations_csv": str(resolved_stations)},
        )

        # ------------------------------------------------------------------
        # Stage 2: Optional Ingestion & Bronze Verification
        # ------------------------------------------------------------------
        current_stage = "ingest_verify"
        t_stage = time.perf_counter()
        if ingest:
            ingest_rc = run_ingestion(
                dataset=cfg.trips.default_dataset,
                year=cfg.trips.default_year,
                month=cfg.trips.default_month,
                raw_root=cfg.raw_root,
                timeout=cfg.timeout_seconds,
                max_download_mb=cfg.max_download_mb,
                skip_existing=True,
                dry_run=dry_run,
            )
            if ingest_rc != 0:
                raise RuntimeError(f"Trip ingestion failed with exit code {ingest_rc}")

        if input_zip is not None:
            if not input_zip.is_file():
                raise FileNotFoundError(f"Input Bronze ZIP not found: {input_zip}")
            zip_path = input_zip
        else:
            raw_trips_dir = cfg.raw_root / "citibike_trips"
            zip_path = resolve_latest_trips_zip(raw_trips_dir)

        with zipfile.ZipFile(zip_path, "r") as zf:
            bad_member = zf.testzip()
            if bad_member:
                raise ValueError(f"Corrupted ZIP archive member '{bad_member}' in {zip_path}")

        bronze_meta = _validate_manifest_if_present(zip_path)
        run_logger.input_info = bronze_meta
        run_logger.record_stage("ingest_verify", "SUCCESS", time.perf_counter() - t_stage, bronze_meta)

        if dry_run:
            run_logger.monitoring = {
                "job_status": "SUCCESS",
                "dry_run": True,
                "freshness_note": f"Dry-run validated Bronze snapshot {bronze_meta['snapshot']}",
            }
            run_logger.mark_success()
            json_log, text_log = run_logger.write_logs(resolved_log_dir, stem=log_stem)
            return {
                "status": "SUCCESS",
                "exit_code": 0,
                "dry_run": True,
                "run_id": run_logger.run_id,
                "log_json": str(json_log),
                "log_text": str(text_log),
                "summary": run_logger.to_sanitized_dict(),
            }

        # ------------------------------------------------------------------
        # Stage 3-5 (ETL + Quality Gate inside isolated staging directory)
        # ------------------------------------------------------------------
        staging_root = resolved_silver.parent / f".staging_{run_logger.run_id}"
        staged_silver = staging_root / "silver"
        staged_gold = staging_root / "gold"
        staging_root.mkdir(parents=True, exist_ok=True)

        spark_etl = create_spark_session(
            app_name="CitiBike-StationPulse-CP6-E2E-ETL",
            shuffle_partitions=cfg.pipeline.shuffle_partitions,
        )
        temp_dir = None
        silver_cached = None
        persisted_silver_cached = None
        try:
            # Stage 3: Silver Processing
            current_stage = "silver_process"
            t_stage = time.perf_counter()
            temp_dir, csv_path = extract_zip_csv(zip_path)
            raw_df = read_raw_trips(spark_etl, csv_path)
            stations_df = read_stations_dim(spark_etl, resolved_stations)

            raw_count = raw_df.count()
            run_logger.input_info["raw_rows"] = raw_count

            silver_accepted, silver_rejected = split_silver_trips(raw_df)
            silver_source = silver_accepted.cache() if cfg.pipeline.use_cache else silver_accepted
            if cfg.pipeline.use_cache:
                silver_cached = silver_source

            silver_trips_dir = staged_silver / "citibike_trips"
            silver_rejected_dir = staged_silver / "citibike_trips_rejected"

            silver_stats = _write_parquet(
                silver_source,
                silver_trips_dir,
                coalesce_n=cfg.pipeline.coalesce_silver,
            )
            rejected_stats = _write_parquet(silver_rejected, silver_rejected_dir, coalesce_n=1)

            persisted_silver = spark_etl.read.parquet(str(silver_trips_dir))
            if cfg.pipeline.use_cache:
                persisted_silver = persisted_silver.cache()
                persisted_silver_cached = persisted_silver

            accepted_count = persisted_silver.count()
            rejected_df = spark_etl.read.parquet(str(silver_rejected_dir))
            rejected_count = rejected_df.count()
            reject_breakdown = {
                r["reject_reason"]: int(r["count"])
                for r in rejected_df.groupBy("reject_reason").count().orderBy("reject_reason").collect()
            }
            if raw_count != accepted_count + rejected_count:
                raise AssertionError(
                    f"Bronze->Silver reconciliation failed: raw={raw_count}, "
                    f"accepted={accepted_count}, rejected={rejected_count}"
                )

            freshness_row = persisted_silver.agg(
                F.min("ride_date").alias("min_date"),
                F.max("ride_date").alias("max_date"),
                F.max("ended_at").alias("max_ended_at"),
            ).collect()[0]

            run_logger.record_stage(
                "silver_process",
                "SUCCESS",
                time.perf_counter() - t_stage,
                {
                    "raw_rows": raw_count,
                    "accepted_rows": accepted_count,
                    "rejected_rows": rejected_count,
                    "silver_bytes": int(silver_stats["total_bytes"]),
                    "rejected_bytes": int(rejected_stats["total_bytes"]),
                    "reject_breakdown": reject_breakdown,
                },
            )

            # Stage 4: Gold Aggregation
            current_stage = "gold_aggregate"
            t_stage = time.perf_counter()
            gold_hourly, gold_daily, gold_member = build_gold_tables(
                persisted_silver,
                stations_df,
                use_broadcast=cfg.pipeline.use_broadcast,
            )
            hourly_stats = _write_parquet(gold_hourly, staged_gold / "gold_hourly_station_flow", coalesce_n=2)
            daily_stats = _write_parquet(gold_daily, staged_gold / "gold_daily_station_flow", coalesce_n=1)
            member_stats = _write_parquet(gold_member, staged_gold / "gold_member_usage", coalesce_n=1)

            gold_hourly_count = spark_etl.read.parquet(str(staged_gold / "gold_hourly_station_flow")).count()
            gold_daily_count = spark_etl.read.parquet(str(staged_gold / "gold_daily_station_flow")).count()
            gold_member_count = spark_etl.read.parquet(str(staged_gold / "gold_member_usage")).count()
            gold_bytes = int(
                hourly_stats["total_bytes"] + daily_stats["total_bytes"] + member_stats["total_bytes"]
            )
            run_logger.record_stage(
                "gold_aggregate",
                "SUCCESS",
                time.perf_counter() - t_stage,
                {
                    "gold_hourly_rows": gold_hourly_count,
                    "gold_daily_rows": gold_daily_count,
                    "gold_member_rows": gold_member_count,
                    "gold_bytes": gold_bytes,
                },
            )

            # Stage 5: Quality Gate on Staged Outputs BEFORE Publishing
            current_stage = "quality_gate"
            t_stage = time.perf_counter()
            gate_result = evaluate_quality_gates(
                spark_etl,
                raw_zip=zip_path,
                silver_dir=staged_silver,
                gold_dir=staged_gold,
                target_date=target_date,
            )
            if not gate_result["all_passed"]:
                failed_checks = [c for c in gate_result["checks"] if c["status"] != "PASS"]
                raise AssertionError(f"Quality gates failed on staged output: {failed_checks}")

            run_logger.record_stage(
                "quality_gate",
                "SUCCESS",
                time.perf_counter() - t_stage,
                {"checks_passed": len(gate_result["checks"]), "checks_total": len(gate_result["checks"])},
            )
        finally:
            if persisted_silver_cached is not None:
                persisted_silver_cached.unpersist()
            if silver_cached is not None:
                silver_cached.unpersist()
            if temp_dir is not None:
                temp_dir.cleanup()
            spark_etl.stop()

        # ------------------------------------------------------------------
        # Stage 6: Atomic-Style Staging Promotion (Spark handles already closed)
        # ------------------------------------------------------------------
        current_stage = "publish"
        t_stage = time.perf_counter()
        _promote_directory(staged_silver, resolved_silver)
        _promote_directory(staged_gold, resolved_gold)
        shutil.rmtree(staging_root, ignore_errors=True)
        staging_root = None
        run_logger.record_stage(
            "publish",
            "SUCCESS",
            time.perf_counter() - t_stage,
            {"silver_dir": str(resolved_silver), "gold_dir": str(resolved_gold)},
        )

        # ------------------------------------------------------------------
        # Stage 7: Serving Queries on Published Gold + Monitoring Freshness
        # ------------------------------------------------------------------
        current_stage = "serve"
        t_stage = time.perf_counter()
        spark_serve = create_spark_session(
            app_name="CitiBike-StationPulse-CP6-Serving",
            shuffle_partitions=cfg.pipeline.shuffle_partitions,
        )
        try:
            serving_res = execute_serving_queries(
                spark_serve,
                gold_dir=resolved_gold,
                target_date=target_date,
                top_n=top_n,
                all_dates=all_dates,
                snapshot_label=bronze_meta["snapshot"],
            )
            if serving_output_md is not None:
                serving_output_md.parent.mkdir(parents=True, exist_ok=True)
                serving_output_md.write_text(render_serving_markdown(serving_res), encoding="utf-8")
        finally:
            spark_serve.stop()

        serving_dur = time.perf_counter() - t_stage
        serving_rows_total = sum(len(q["rows"]) for q in serving_res["queries"].values())
        run_logger.record_stage(
            "serve",
            "SUCCESS",
            serving_dur,
            {
                "filter_applied": serving_res["filter_applied"],
                "serving_rows_returned": serving_rows_total,
                "serving_output_md": str(serving_output_md) if serving_output_md else None,
            },
        )

        reject_rate = round((rejected_count / raw_count) * 100.0, 2) if raw_count else 0.0
        run_logger.metrics = {
            "raw_rows": raw_count,
            "accepted_rows": accepted_count,
            "rejected_rows": rejected_count,
            "reject_rate_pct": reject_rate,
            "reject_breakdown": reject_breakdown,
            "gold_hourly_rows": gold_hourly_count,
            "gold_daily_rows": gold_daily_count,
            "gold_member_rows": gold_member_count,
            "silver_bytes": int(silver_stats["total_bytes"]),
            "rejected_bytes": int(rejected_stats["total_bytes"]),
            "gold_bytes": gold_bytes,
            "serving_runtime_sec": round(serving_dur, 4),
            "serving_rows_returned": serving_rows_total,
        }
        run_logger.monitoring = {
            "job_status": "SUCCESS",
            "reject_rate_pct": reject_rate,
            "serving_error_rate_pct": 0.0,
            "serving_query_latency_sec": round(serving_dur, 4),
            "freshness_min_ride_date": str(freshness_row["min_date"]) if freshness_row["min_date"] else None,
            "freshness_max_ride_date": str(freshness_row["max_date"]) if freshness_row["max_date"] else None,
            "freshness_max_ended_at": str(freshness_row["max_ended_at"]) if freshness_row["max_ended_at"] else None,
            "freshness_note": f"Batch snapshot {bronze_meta['snapshot']} published to Gold Parquet",
        }
        run_logger.mark_success()

        json_log, text_log = run_logger.write_logs(resolved_log_dir, stem=log_stem)
        summary_dict = run_logger.to_sanitized_dict()

        print("=" * 72)
        print(f"CITIBIKE-STATIONPULSE E2E PIPELINE [SUCCESS] | RUN_ID={run_logger.run_id}")
        print(
            f"Bronze={raw_count:,} -> Silver={accepted_count:,} + Rejected={rejected_count:,} | "
            f"Gold=({gold_hourly_count:,}, {gold_daily_count:,}, {gold_member_count:,}) | "
            f"Serving={serving_rows_total} rows | Runtime={summary_dict['metrics']['total_runtime_sec']:.2f}s"
        )
        print(f"Logs saved: {text_log} & {json_log}")
        print("=" * 72)

        return {
            "status": "SUCCESS",
            "exit_code": 0,
            "dry_run": False,
            "run_id": run_logger.run_id,
            "silver_dir": str(resolved_silver),
            "gold_dir": str(resolved_gold),
            "log_json": str(json_log),
            "log_text": str(text_log),
            "serving": {
                k: {
                    "columns": v["columns"],
                    "rows": v["rows"],
                }
                for k, v in serving_res["queries"].items()
            },
            "summary": summary_dict,
        }

    except Exception as exc:
        run_logger.record_stage(current_stage, "FAILED", 0.0, {"error": str(exc)})
        run_logger.mark_failed(current_stage, exc)
        if staging_root is not None and staging_root.exists():
            shutil.rmtree(staging_root, ignore_errors=True)
        try:
            json_log, text_log = run_logger.write_logs(resolved_log_dir, stem=log_stem)
        except Exception:
            json_log, text_log = None, None

        sanitized_summary = run_logger.to_sanitized_dict()
        print(
            f"[FAILED] stage={current_stage} | error={sanitized_summary['error']}",
            file=sys.stderr,
        )
        if text_log:
            print(f"[FAILED] Sanitized failure log: {text_log}", file=sys.stderr)
        return {
            "status": "FAILED",
            "exit_code": 1,
            "run_id": run_logger.run_id,
            "failed_stage": current_stage,
            "log_json": str(json_log) if json_log else None,
            "log_text": str(text_log) if text_log else None,
            "summary": sanitized_summary,
        }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Checkpoint 6 Unified End-to-End Batch Pipeline (Source -> Bronze -> Silver -> Gold -> Serve)"
    )
    parser.add_argument("--config", type=Path, default=None, help="Optional explicit YAML config path")
    parser.add_argument("--input-zip", type=Path, default=None, help="Explicit Bronze trip ZIP path")
    parser.add_argument("--stations-csv", type=Path, default=None, help="Explicit station dimension CSV path")
    parser.add_argument("--output-dir", type=Path, default=None, help="Sandbox/target root for silver/, gold/, logs/")
    parser.add_argument("--silver-dir", type=Path, default=None, help="Explicit Silver Parquet output dir")
    parser.add_argument("--gold-dir", type=Path, default=None, help="Explicit Gold Parquet output dir")
    parser.add_argument("--log-dir", type=Path, default=None, help="Directory for structured run logs")
    parser.add_argument("--serving-output-md", type=Path, default=None, help="Optional Markdown path for Serving output")
    parser.add_argument("--date", default=None, help="Serving target ride_date YYYY-MM-DD (default from config)")
    parser.add_argument("--all-dates", action="store_true", help="Aggregate serving station query across all dates")
    parser.add_argument("--top-n", type=int, default=None, help="Top-N stations in serving output")
    parser.add_argument("--env", default=None, help="Execution environment label (local | sandbox | prod)")
    parser.add_argument("--mode", default=None, help="Execution mode (batch)")
    parser.add_argument("--partitions", type=int, default=None, help="Spark shuffle partitions override")
    parser.add_argument("--coalesce", type=int, default=None, help="Silver Parquet file count override")
    parser.add_argument("--no-broadcast", action="store_true", help="Disable broadcast join for baseline testing")
    parser.add_argument("--no-cache", action="store_true", help="Disable DataFrame caching for baseline testing")
    parser.add_argument("--ingest", action="store_true", help="Run ingest_trips --skip-existing before processing")
    parser.add_argument("--dry-run", action="store_true", help="Validate config, input ZIP, and manifest without writing")
    parser.add_argument("--log-stem", default=None, help="Optional fixed filename stem for run logs")
    args = parser.parse_args()

    result = run_e2e_pipeline(
        config_path=args.config,
        input_zip=args.input_zip,
        stations_csv=args.stations_csv,
        output_dir=args.output_dir,
        silver_dir=args.silver_dir,
        gold_dir=args.gold_dir,
        log_dir=args.log_dir,
        serving_output_md=args.serving_output_md,
        target_date=args.date,
        all_dates=args.all_dates,
        top_n=args.top_n,
        env_name=args.env,
        mode=args.mode,
        shuffle_partitions=args.partitions,
        coalesce_silver=args.coalesce,
        use_broadcast=False if args.no_broadcast else None,
        use_cache=False if args.no_cache else None,
        ingest=args.ingest,
        dry_run=args.dry_run,
        log_stem=args.log_stem,
    )
    sys.exit(result["exit_code"])


if __name__ == "__main__":
    main()
