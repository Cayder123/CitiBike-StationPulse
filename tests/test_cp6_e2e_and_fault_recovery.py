"""Checkpoint 6 3-Level Test Suite: Unit/Data, Integration, and End-to-End (T01-T06)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from src.common.config import PipelineConfig
from src.common.run_logging import RunLogger
from src.common.spark_runtime import create_spark_session
from src.quality_gate_cp5 import _snapshot_medallion_state
from src.run_pipeline import run_e2e_pipeline
from src.verify_cp6 import _write_t01_happy_fixture, _write_t02_quality_fixture


# ==============================================================================
# LEVEL 1: UNIT / DATA TESTS (Config, Logging Sanitization, Quality Rules)
# ==============================================================================


def test_config_validation_rejects_missing_bad_yaml_and_unsupported_mode(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        PipelineConfig.load(tmp_path / "missing.yaml")

    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("storage: [unclosed", encoding="utf-8")
    with pytest.raises(ValueError, match="Failed to parse YAML"):
        PipelineConfig.load(bad_yaml)

    unsupported_mode_yaml = tmp_path / "stream_mode.yaml"
    unsupported_mode_yaml.write_text("pipeline:\n  mode: streaming\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported pipeline mode"):
        PipelineConfig.load(unsupported_mode_yaml)


def test_run_logger_sanitizes_secrets_tokens_and_user_paths(tmp_path: Path):
    tracker = RunLogger(mode="batch", env="sandbox")
    tracker.config_info = {
        "api_key": "super_secret_key_123",
        "token": "tok_abc_999",
        "endpoint": "https://user:pass123@example.com/feed?token=secret_q&ok=1",
        "local_path": r"C:\Users\SensitiveUser\Desktop\data.zip",
    }
    tracker.mark_failed(
        "ingest_verify",
        RuntimeError("Failed calling https://u:pw@host/x?api_key=xyz Authorization: Bearer my_jwt_token"),
    )
    json_path, text_path = tracker.write_logs(tmp_path, stem="sanitized_test")

    json_text = json_path.read_text(encoding="utf-8")
    plain_text = text_path.read_text(encoding="utf-8")

    for raw_secret in ("super_secret_key_123", "tok_abc_999", "pass123", "secret_q", "my_jwt_token", "SensitiveUser"):
        assert raw_secret not in json_text
        assert raw_secret not in plain_text

    assert "[REDACTED]" in json_text
    assert "<USER>" in json_text


def test_t02_quality_reject_rules_and_reconciliation(tmp_path: Path):
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    in_dir.mkdir()
    zip_path, stations_csv = _write_t02_quality_fixture(in_dir)

    res = run_e2e_pipeline(
        input_zip=zip_path,
        stations_csv=stations_csv,
        output_dir=out_dir,
        target_date="2024-01-15",
        env_name="sandbox",
        shuffle_partitions=2,
        coalesce_silver=1,
    )
    assert res["exit_code"] == 0
    metrics = res["summary"]["metrics"]
    assert metrics["raw_rows"] == 9
    assert metrics["accepted_rows"] == 4
    assert metrics["rejected_rows"] == 5
    assert metrics["reject_breakdown"] == {
        "duplicate_ride_id": 1,
        "invalid_timestamp": 1,
        "non_positive_duration": 1,
        "null_ride_id": 1,
        "same_station_under_1min": 1,
    }


# ==============================================================================
# LEVEL 2: INTEGRATION TESTS (Preflight Dry-Run & Fault Staging Protection)
# ==============================================================================


def test_dry_run_preflight_validates_without_writing_outputs(tmp_path: Path):
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    in_dir.mkdir()
    zip_path, stations_csv = _write_t01_happy_fixture(in_dir)

    res = run_e2e_pipeline(
        input_zip=zip_path,
        stations_csv=stations_csv,
        output_dir=out_dir,
        env_name="sandbox",
        dry_run=True,
    )
    assert res["exit_code"] == 0
    assert res["dry_run"] is True
    assert not (out_dir / "silver").exists()
    assert not (out_dir / "gold").exists()
    assert Path(res["log_json"]).is_file()


def test_corrupted_zip_fails_safely_and_preserves_prior_output(tmp_path: Path):
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    in_dir.mkdir()
    zip_path, stations_csv = _write_t01_happy_fixture(in_dir)

    ok_res = run_e2e_pipeline(
        input_zip=zip_path,
        stations_csv=stations_csv,
        output_dir=out_dir,
        target_date="2024-01-15",
        env_name="sandbox",
        shuffle_partitions=2,
        coalesce_silver=1,
    )
    assert ok_res["exit_code"] == 0

    spark = create_spark_session("CP6-CorruptZip-Pre", shuffle_partitions=2)
    try:
        before_state = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()

    bad_zip = tmp_path / "corrupt.zip"
    bad_zip.write_bytes(b"not a valid zip archive payload")

    bad_res = run_e2e_pipeline(
        input_zip=bad_zip,
        stations_csv=stations_csv,
        output_dir=out_dir,
        target_date="2024-01-15",
        env_name="sandbox",
        shuffle_partitions=2,
        coalesce_silver=1,
    )
    assert bad_res["exit_code"] == 1
    assert bad_res["status"] == "FAILED"
    assert bad_res["failed_stage"] == "ingest_verify"

    spark = create_spark_session("CP6-CorruptZip-Post", shuffle_partitions=2)
    try:
        after_state = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()

    assert after_state == before_state


# ==============================================================================
# LEVEL 3: END-TO-END CLI TESTS (T01 Happy, T04 Rerun, T05 Fault, T06 Recovery)
# ==============================================================================


def test_cli_e2e_t01_happy_t04_rerun_t05_fault_t06_recovery(tmp_path: Path):
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    log_dir = tmp_path / "logs"
    in_dir.mkdir()
    zip_path, stations_csv = _write_t01_happy_fixture(in_dir)

    base_cmd = [
        sys.executable,
        "src/run_pipeline.py",
        "--input-zip",
        str(zip_path),
        "--stations-csv",
        str(stations_csv),
        "--output-dir",
        str(out_dir),
        "--log-dir",
        str(log_dir),
        "--date",
        "2024-01-15",
        "--env",
        "sandbox",
        "--partitions",
        "2",
        "--coalesce",
        "1",
    ]

    # T01: Happy Path CLI
    p1 = subprocess.run([*base_cmd, "--log-stem", "t01"], capture_output=True, text=True, check=False)
    assert p1.returncode == 0, p1.stderr
    t01_log = json.loads((log_dir / "t01.json").read_text(encoding="utf-8"))
    assert t01_log["status"] == "SUCCESS"
    assert t01_log["metrics"]["accepted_rows"] == 6
    assert t01_log["metrics"]["rejected_rows"] == 0

    spark = create_spark_session("CP6-CLI-Run1", shuffle_partitions=2)
    try:
        state_1 = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()

    # T04: Rerun CLI
    p2 = subprocess.run([*base_cmd, "--log-stem", "t04"], capture_output=True, text=True, check=False)
    assert p2.returncode == 0, p2.stderr
    spark = create_spark_session("CP6-CLI-Run2", shuffle_partitions=2)
    try:
        state_2 = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()
    assert state_1 == state_2

    # T05: Fault CLI (missing input)
    fault_cmd = [
        sys.executable,
        "src/run_pipeline.py",
        "--input-zip",
        str(tmp_path / "nope.zip"),
        "--stations-csv",
        str(stations_csv),
        "--output-dir",
        str(out_dir),
        "--log-dir",
        str(log_dir),
        "--log-stem",
        "t05",
        "--env",
        "sandbox",
    ]
    p_fault = subprocess.run(fault_cmd, capture_output=True, text=True, check=False)
    assert p_fault.returncode != 0
    t05_log = json.loads((log_dir / "t05.json").read_text(encoding="utf-8"))
    assert t05_log["status"] == "FAILED"
    assert t05_log["failed_stage"] == "ingest_verify"

    spark = create_spark_session("CP6-CLI-PostFault", shuffle_partitions=2)
    try:
        state_post_fault = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()
    assert state_post_fault == state_1

    # T06: Recovery CLI
    p_rec = subprocess.run([*base_cmd, "--log-stem", "t06"], capture_output=True, text=True, check=False)
    assert p_rec.returncode == 0, p_rec.stderr
    spark = create_spark_session("CP6-CLI-Recover", shuffle_partitions=2)
    try:
        state_recover = _snapshot_medallion_state(spark, out_dir / "silver", out_dir / "gold")
    finally:
        spark.stop()
    assert state_recover == state_1
