"""Checkpoint 6 Acceptance Test Runner (T01 - T06) & Evidence Exporter.

Executes all 6 mandatory Checkpoint 6 test scenarios against isolated sandboxes
and the real JC-202401 snapshot, validates Expected vs Actual results strictly,
saves sanitized logs under reports/logs/, and outputs reports/test-results.csv.
"""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any

from pyspark.sql import functions as F

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.hashing import calculate_sha256_file
from src.common.manifest import get_git_commit_hash
from src.common.run_logging import sanitize_value
from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    resolve_latest_trips_zip,
)
from src.quality_gate_cp5 import _snapshot_medallion_state
from src.run_pipeline import run_e2e_pipeline

DEFAULT_RESULTS_CSV = PROJECT_ROOT / "reports" / "test-results.csv"
DEFAULT_LOGS_DIR = PROJECT_ROOT / "reports" / "logs"

CSV_FIELDNAMES = ["ID", "Expected", "Actual", "Status", "Evidence"]


def _write_t01_happy_fixture(base_dir: Path) -> tuple[Path, Path]:
    """Deterministic 6-trip happy-path fixture on 2024-01-15 with known Gold/Serving totals."""
    zip_path = base_dir / "JC-202401-citibike-tripdata.csv.zip"
    stations_csv = base_dir / "station_dimension.csv"

    rows = [
        "ride_id,rideable_type,started_at,ended_at,start_station_name,start_station_id,end_station_name,end_station_id,start_lat,start_lng,end_lat,end_lng,member_casual",
        "H001,classic_bike,2024-01-15 08:00:00,2024-01-15 08:10:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "H002,classic_bike,2024-01-15 08:15:00,2024-01-15 08:25:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "H003,electric_bike,2024-01-15 09:00:00,2024-01-15 09:10:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "H004,classic_bike,2024-01-15 10:00:00,2024-01-15 10:05:00,Beta,ST2,Alpha,ST1,40.72,-74.04,40.71,-74.03,member",
        "H005,electric_bike,2024-01-15 11:00:00,2024-01-15 11:15:00,Alpha,ST1,Gamma,ST3,40.71,-74.03,40.73,-74.05,casual",
        "H006,classic_bike,2024-01-15 12:00:00,2024-01-15 12:15:00,Gamma,ST3,Beta,ST2,40.73,-74.05,40.72,-74.04,casual",
    ]
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("JC-202401-citibike-tripdata.csv", "\n".join(rows))

    stations_csv.write_text(
        "\n".join(
            [
                "station_id,station_name,lat,lng,capacity",
                "ST1,Alpha,40.71,-74.03,20",
                "ST2,Beta,40.72,-74.04,25",
                "ST3,Gamma,40.73,-74.05,15",
            ]
        ),
        encoding="utf-8",
    )
    return zip_path, stations_csv


def _write_t02_quality_fixture(base_dir: Path) -> tuple[Path, Path]:
    """Deterministic 9-row fixture containing all 5 reject categories plus 4 valid trips."""
    zip_path = base_dir / "JC-202401-citibike-tripdata.csv.zip"
    stations_csv = base_dir / "station_dimension.csv"

    rows = [
        "ride_id,rideable_type,started_at,ended_at,start_station_name,start_station_id,end_station_name,end_station_id,start_lat,start_lng,end_lat,end_lng,member_casual",
        "Q001,classic_bike,2024-01-15 08:00:00,2024-01-15 08:10:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "Q001,classic_bike,2024-01-15 08:05:00,2024-01-15 08:15:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        ",electric_bike,2024-01-15 09:00:00,2024-01-15 09:05:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,casual",
        "Q002,classic_bike,not-a-timestamp,2024-01-15 09:10:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "Q003,classic_bike,2024-01-15 10:00:00,2024-01-15 10:00:00,Alpha,ST1,Beta,ST2,40.71,-74.03,40.72,-74.04,member",
        "Q004,electric_bike,2024-01-15 10:30:00,2024-01-15 10:30:30,Alpha,ST1,Alpha,ST1,40.71,-74.03,40.71,-74.03,member",
        "Q005,classic_bike,2024-01-15 11:00:00,2024-01-15 11:20:00,Beta,ST2,Alpha,ST1,40.72,-74.04,40.71,-74.03,casual",
        "Q006,electric_bike,2024-01-15 11:10:00,2024-01-15 11:15:00,Alpha,ST1,,,40.71,-74.03,,,member",
        "Q007,classic_bike,2024-01-15 12:00:00,2024-01-15 12:10:00,Beta,ST2,Alpha,ST1,40.72,-74.04,40.71,-74.03,member",
    ]
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("JC-202401-citibike-tripdata.csv", "\n".join(rows))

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
    return zip_path, stations_csv


def _rel(path_str: str | Path) -> str:
    p = Path(path_str)
    try:
        return str(p.resolve().relative_to(PROJECT_ROOT.resolve())).replace("\\", "/")
    except Exception:
        return str(sanitize_value(str(p)))


def run_cp6_acceptance(
    results_csv: Path = DEFAULT_RESULTS_CSV,
    logs_dir: Path = DEFAULT_LOGS_DIR,
) -> list[dict[str, str]]:
    """Run T01-T06 end-to-end verification tests and persist test-results.csv + sanitized logs."""
    configure_windows_spark_env()
    logs_dir.mkdir(parents=True, exist_ok=True)
    commit_hash = (get_git_commit_hash() or "unknown")[:7]
    real_zip = resolve_latest_trips_zip()
    real_stations = PROJECT_ROOT / "data" / "dim_stations" / "station_dimension.csv"

    results: list[dict[str, str]] = []

    with tempfile.TemporaryDirectory(prefix="stationpulse_cp6_tests_") as tmp_root_str:
        tmp_root = Path(tmp_root_str)

        # ==================================================================
        # T01 - Happy Path (Deterministic Fixture E2E)
        # ==================================================================
        t01_in = tmp_root / "t01_input"
        t01_out = tmp_root / "t01_out"
        t01_in.mkdir(parents=True, exist_ok=True)
        t01_zip, t01_stations = _write_t01_happy_fixture(t01_in)

        t01_res = run_e2e_pipeline(
            input_zip=t01_zip,
            stations_csv=t01_stations,
            output_dir=t01_out,
            log_dir=logs_dir,
            log_stem="t01_happy_path",
            target_date="2024-01-15",
            env_name="sandbox",
            shuffle_partitions=2,
            coalesce_silver=1,
        )
        t01_m = t01_res["summary"]["metrics"]
        t01_deficit = t01_res.get("serving", {}).get("deficit_stations", {}).get("rows", [])
        t01_surplus = t01_res.get("serving", {}).get("surplus_stations", {}).get("rows", [])
        t01_member = t01_res.get("serving", {}).get("member_usage", {}).get("rows", [])

        spark_t01 = create_spark_session("CP6-Verify-T01", shuffle_partitions=2)
        try:
            t01_state = _snapshot_medallion_state(spark_t01, t01_out / "silver", t01_out / "gold")
        finally:
            spark_t01.stop()

        t01_top_def = (t01_deficit[0]["station_id"], t01_deficit[0]["net_flow"]) if t01_deficit else None
        t01_top_sur = (t01_surplus[0]["station_id"], t01_surplus[0]["net_flow"]) if t01_surplus else None
        t01_pass = (
            t01_res["exit_code"] == 0
            and t01_m["raw_rows"] == 6
            and t01_m["accepted_rows"] == 6
            and t01_m["rejected_rows"] == 0
            and t01_state["gold_daily_station_flow"]["departures_sum"] == 6
            and t01_state["gold_daily_station_flow"]["arrivals_sum"] == 6
            and t01_state["gold_daily_station_flow"]["net_flow_sum"] == 0
            and t01_state["gold_member_usage"]["trips_sum"] == 6
            and t01_top_def == ("ST1", -3)
            and t01_top_sur == ("ST2", 3)
            and len(t01_member) == 2
        )
        results.append(
            {
                "ID": "T01 - Happy path",
                "Expected": "6 valid trips -> Silver=6, Rejected=0; Gold daily dep=6, arr=6, net=0; Serving deficit=ST1(-3), surplus=ST2(+3)",
                "Actual": (
                    f"exit={t01_res['exit_code']}; Silver={t01_m['accepted_rows']}, Rejected={t01_m['rejected_rows']}; "
                    f"Gold daily dep={t01_state['gold_daily_station_flow']['departures_sum']}, "
                    f"arr={t01_state['gold_daily_station_flow']['arrivals_sum']}, "
                    f"net={t01_state['gold_daily_station_flow']['net_flow_sum']}; "
                    f"deficit={t01_top_def}, surplus={t01_top_sur}"
                ),
                "Status": "PASS" if t01_pass else "FAIL",
                "Evidence": f"{_rel(t01_res['log_text'])} | {_rel(t01_res['log_json'])} | commit {commit_hash}",
            }
        )

        # ==================================================================
        # T02 - Quality (Null, Duplicate, Invalid Timestamp, Rule Violations)
        # ==================================================================
        t02_in = tmp_root / "t02_input"
        t02_out = tmp_root / "t02_out"
        t02_in.mkdir(parents=True, exist_ok=True)
        t02_zip, t02_stations = _write_t02_quality_fixture(t02_in)

        t02_res = run_e2e_pipeline(
            input_zip=t02_zip,
            stations_csv=t02_stations,
            output_dir=t02_out,
            log_dir=logs_dir,
            log_stem="t02_quality",
            target_date="2024-01-15",
            env_name="sandbox",
            shuffle_partitions=2,
            coalesce_silver=1,
        )
        t02_m = t02_res["summary"]["metrics"]
        expected_reasons = {
            "duplicate_ride_id": 1,
            "invalid_timestamp": 1,
            "non_positive_duration": 1,
            "null_ride_id": 1,
            "same_station_under_1min": 1,
        }
        t02_pass = (
            t02_res["exit_code"] == 0
            and t02_m["raw_rows"] == 9
            and t02_m["accepted_rows"] == 4
            and t02_m["rejected_rows"] == 5
            and t02_m["reject_breakdown"] == expected_reasons
        )
        results.append(
            {
                "ID": "T02 - Quality",
                "Expected": "9 raw -> Accepted=4, Rejected=5 (1 null_ride_id, 1 duplicate_ride_id, 1 invalid_timestamp, 1 non_positive_duration, 1 same_station_under_1min)",
                "Actual": (
                    f"exit={t02_res['exit_code']}; raw={t02_m['raw_rows']}, accepted={t02_m['accepted_rows']}, "
                    f"rejected={t02_m['rejected_rows']}; breakdown={t02_m['reject_breakdown']}"
                ),
                "Status": "PASS" if t02_pass else "FAIL",
                "Evidence": f"{_rel(t02_res['log_text'])} | {_rel(t02_res['log_json'])} | commit {commit_hash}",
            }
        )

        # ==================================================================
        # T03 - Reconciliation (Real Snapshot JC-202401 Grain & KPI Sums)
        # ==================================================================
        t03_res = run_e2e_pipeline(
            input_zip=real_zip,
            stations_csv=real_stations,
            silver_dir=PROJECT_ROOT / "data" / "silver",
            gold_dir=PROJECT_ROOT / "data" / "gold",
            log_dir=logs_dir,
            log_stem="t03_reconciliation_jc202401",
            serving_output_md=PROJECT_ROOT / "reports" / "serving_output_sample.md",
            target_date="2024-01-15",
            env_name="local",
        )
        t03_m = t03_res["summary"]["metrics"]

        spark_t03 = create_spark_session("CP6-Verify-T03", shuffle_partitions=4)
        try:
            real_state_run1 = _snapshot_medallion_state(
                spark_t03, PROJECT_ROOT / "data" / "silver", PROJECT_ROOT / "data" / "gold"
            )
            silver_df = spark_t03.read.parquet(str(PROJECT_ROOT / "data" / "silver" / "citibike_trips"))
            null_start = silver_df.filter(F.col("start_station_id").isNull()).count()
            null_end = silver_df.filter(F.col("end_station_id").isNull()).count()
            hourly_df = spark_t03.read.parquet(str(PROJECT_ROOT / "data" / "gold" / "gold_hourly_station_flow"))
            daily_df = spark_t03.read.parquet(str(PROJECT_ROOT / "data" / "gold" / "gold_daily_station_flow"))
            member_df = spark_t03.read.parquet(str(PROJECT_ROOT / "data" / "gold" / "gold_member_usage"))
            grain_ok = (
                hourly_df.count() == hourly_df.select("station_id", "ride_date", "ride_hour").distinct().count()
                and daily_df.count() == daily_df.select("station_id", "ride_date").distinct().count()
                and member_df.count() == member_df.select("member_casual", "day_type").distinct().count()
            )
        finally:
            spark_t03.stop()

        h_st = real_state_run1["gold_hourly_station_flow"]
        d_st = real_state_run1["gold_daily_station_flow"]
        m_st = real_state_run1["gold_member_usage"]
        t03_pass = (
            t03_res["exit_code"] == 0
            and grain_ok
            and t03_m["raw_rows"] == 50661
            and t03_m["accepted_rows"] == 49838
            and t03_m["rejected_rows"] == 823
            and m_st["trips_sum"] == 49838
            and d_st["departures_sum"] == h_st["departures_sum"] == 49838 - null_start
            and d_st["arrivals_sum"] == h_st["arrivals_sum"] == 49838 - null_end
            and d_st["net_flow_sum"] == h_st["net_flow_sum"] == (49838 - null_end) - (49838 - null_start)
        )
        results.append(
            {
                "ID": "T03 - Reconciliation",
                "Expected": "JC-202401: Bronze(50,661)=Silver(49,838)+Rej(823); Member=49,838; Dep=49,837(1 null start); Arr=49,671(167 null end); Net=-166; unique grain",
                "Actual": (
                    f"Bronze={t03_m['raw_rows']:,}, Silver={t03_m['accepted_rows']:,}, Rej={t03_m['rejected_rows']:,}; "
                    f"Member={m_st['trips_sum']:,}, Dep={d_st['departures_sum']:,}(null={null_start}), "
                    f"Arr={d_st['arrivals_sum']:,}(null={null_end}), Net={d_st['net_flow_sum']:,}; grain_ok={grain_ok}"
                ),
                "Status": "PASS" if t03_pass else "FAIL",
                "Evidence": f"{_rel(t03_res['log_text'])} | reports/serving_output_sample.md | commit {commit_hash}",
            }
        )

        # ==================================================================
        # T04 - Rerun (Idempotency on same JC-202401 snapshot)
        # ==================================================================
        bronze_sha_before = calculate_sha256_file(real_zip)
        t04_res = run_e2e_pipeline(
            input_zip=real_zip,
            stations_csv=real_stations,
            silver_dir=PROJECT_ROOT / "data" / "silver",
            gold_dir=PROJECT_ROOT / "data" / "gold",
            log_dir=logs_dir,
            log_stem="t04_rerun_idempotency",
            target_date="2024-01-15",
            env_name="local",
        )
        bronze_sha_after = calculate_sha256_file(real_zip)

        spark_t04 = create_spark_session("CP6-Verify-T04", shuffle_partitions=4)
        try:
            real_state_run2 = _snapshot_medallion_state(
                spark_t04, PROJECT_ROOT / "data" / "silver", PROJECT_ROOT / "data" / "gold"
            )
        finally:
            spark_t04.stop()

        serving_match_t04 = t03_res["serving"] == t04_res.get("serving")
        digests_match = real_state_run1 == real_state_run2
        bronze_immutable = bronze_sha_before == bronze_sha_after
        t04_pass = t04_res["exit_code"] == 0 and digests_match and bronze_immutable and serving_match_t04

        results.append(
            {
                "ID": "T04 - Rerun",
                "Expected": "Run 2 on same JC-202401 snapshot matches Run 1 row counts, totals, logical SHA-256 digests (5 tables + serving), Bronze immutable",
                "Actual": (
                    f"exit={t04_res['exit_code']}; digests_match={digests_match}; serving_match={serving_match_t04}; "
                    f"bronze_immutable={bronze_immutable}; silver_digest={real_state_run2['silver_trips']['digest'][:16]}..."
                ),
                "Status": "PASS" if t04_pass else "FAIL",
                "Evidence": f"{_rel(t04_res['log_text'])} | {_rel(t04_res['log_json'])} | commit {commit_hash}",
            }
        )

        # ==================================================================
        # T05 - Fault (Sandboxed missing input & bad config; NO bad output)
        # ==================================================================
        missing_zip = tmp_root / "does_not_exist.zip"
        missing_cfg = tmp_root / "missing_config.yaml"

        fault_a = subprocess.run(
            [
                sys.executable,
                str(PROJECT_ROOT / "src" / "run_pipeline.py"),
                "--input-zip",
                str(missing_zip),
                "--stations-csv",
                str(t01_stations),
                "--output-dir",
                str(t01_out),
                "--log-dir",
                str(logs_dir),
                "--log-stem",
                "t05_fault_missing_input",
                "--env",
                "sandbox",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        fault_b = subprocess.run(
            [
                sys.executable,
                str(PROJECT_ROOT / "src" / "run_pipeline.py"),
                "--config",
                str(missing_cfg),
                "--input-zip",
                str(t01_zip),
                "--stations-csv",
                str(t01_stations),
                "--output-dir",
                str(t01_out),
                "--log-dir",
                str(logs_dir),
                "--log-stem",
                "t05_fault_bad_config",
                "--env",
                "sandbox",
            ],
            capture_output=True,
            text=True,
            check=False,
        )

        fault_a_json = json.loads((logs_dir / "t05_fault_missing_input.json").read_text(encoding="utf-8"))
        fault_b_json = json.loads((logs_dir / "t05_fault_bad_config.json").read_text(encoding="utf-8"))

        spark_t05 = create_spark_session("CP6-Verify-T05", shuffle_partitions=2)
        try:
            post_fault_state = _snapshot_medallion_state(spark_t05, t01_out / "silver", t01_out / "gold")
        finally:
            spark_t05.stop()

        prior_preserved = post_fault_state == t01_state
        t05_pass = (
            fault_a.returncode != 0
            and fault_b.returncode != 0
            and fault_a_json["status"] == "FAILED"
            and fault_a_json["failed_stage"] == "ingest_verify"
            and fault_b_json["status"] == "FAILED"
            and fault_b_json["failed_stage"] == "preflight"
            and prior_preserved
        )
        results.append(
            {
                "ID": "T05 - Fault",
                "Expected": "Missing input & invalid config fail with exit!=0, status=FAILED log, and prior valid sandbox Silver/Gold outputs untouched",
                "Actual": (
                    f"rc_missing_input={fault_a.returncode} (stage={fault_a_json['failed_stage']}), "
                    f"rc_bad_config={fault_b.returncode} (stage={fault_b_json['failed_stage']}); "
                    f"prior_output_preserved={prior_preserved}"
                ),
                "Status": "PASS" if t05_pass else "FAIL",
                "Evidence": (
                    f"{_rel(logs_dir / 't05_fault_missing_input.log')} | "
                    f"{_rel(logs_dir / 't05_fault_bad_config.log')} | commit {commit_hash}"
                ),
            }
        )

        # ==================================================================
        # T06 - Recovery (Restore valid input/config in sandbox & compare T01)
        # ==================================================================
        recover_proc = subprocess.run(
            [
                sys.executable,
                str(PROJECT_ROOT / "src" / "run_pipeline.py"),
                "--config",
                str(PROJECT_ROOT / "config" / "project.example.yaml"),
                "--input-zip",
                str(t01_zip),
                "--stations-csv",
                str(t01_stations),
                "--output-dir",
                str(t01_out),
                "--log-dir",
                str(logs_dir),
                "--log-stem",
                "t06_recovery",
                "--date",
                "2024-01-15",
                "--env",
                "sandbox",
                "--partitions",
                "2",
                "--coalesce",
                "1",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        recover_json = json.loads((logs_dir / "t06_recovery.json").read_text(encoding="utf-8"))

        spark_t06 = create_spark_session("CP6-Verify-T06", shuffle_partitions=2)
        try:
            recovered_state = _snapshot_medallion_state(spark_t06, t01_out / "silver", t01_out / "gold")
        finally:
            spark_t06.stop()

        matches_t01 = recovered_state == t01_state
        t06_pass = recover_proc.returncode == 0 and recover_json["status"] == "SUCCESS" and matches_t01
        results.append(
            {
                "ID": "T06 - Recovery",
                "Expected": "Restore valid input/config -> exit=0, status=SUCCESS, recovered Silver/Gold digests match T01 100%",
                "Actual": (
                    f"exit={recover_proc.returncode}, status={recover_json['status']}, "
                    f"matches_t01_digests={matches_t01}, silver_rows={recovered_state['silver_trips']['count']}"
                ),
                "Status": "PASS" if t06_pass else "FAIL",
                "Evidence": f"{_rel(logs_dir / 't06_recovery.log')} | {_rel(logs_dir / 't06_recovery.json')} | commit {commit_hash}",
            }
        )

    results_csv.parent.mkdir(parents=True, exist_ok=True)
    with results_csv.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDNAMES)
        writer.writeheader()
        writer.writerows(results)

    print("\n" + "=" * 72)
    print("CHECKPOINT 6 ACCEPTANCE TEST MATRIX (T01 - T06)")
    print("=" * 72)
    for row in results:
        print(f"[{row['Status']}] {row['ID']}: {row['Actual']}")
    print(f"[SAVED] {results_csv}")
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Checkpoint 6 Mandatory Tests T01-T06")
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_RESULTS_CSV)
    parser.add_argument("--logs-dir", type=Path, default=DEFAULT_LOGS_DIR)
    args = parser.parse_args()

    rows = run_cp6_acceptance(results_csv=args.output_csv, logs_dir=args.logs_dir)
    if not all(r["Status"] == "PASS" for r in rows):
        sys.exit(1)


if __name__ == "__main__":
    main()
