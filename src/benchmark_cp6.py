"""Checkpoint 6 End-to-End Pipeline Benchmark (Baseline vs Optimized Config).

Follows the Slide 20 Benchmark Protocol:
1. Same input snapshot (JC-202401), same machine, same full E2E pipeline + serving action.
2. 1 excluded warm-up run per config + >= 3 alternating measured rounds.
3. Full logical correctness verification (5 Silver/Gold SHA-256 digests + Serving output match).
4. Record every run time, median, mean, stdev, CV%, speedup, output sizes, and KEEP/REVERT decision.
"""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

project_root = Path(__file__).resolve().parents[1]
if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))

from src.common.spark_runtime import (
    PROJECT_ROOT,
    configure_windows_spark_env,
    create_spark_session,
    resolve_latest_trips_zip,
)
from src.quality_gate_cp5 import _snapshot_medallion_state
from src.run_pipeline import run_e2e_pipeline

DEFAULT_BENCHMARK_CSV = PROJECT_ROOT / "reports" / "benchmark_cp6.csv"
DEFAULT_BENCHMARK_LOG = PROJECT_ROOT / "reports" / "logs" / "benchmark_cp6.log"

CONFIGS = [
    {
        "config_id": "B0_baseline_e2e",
        "description": "E2E Baseline (shuffle.partitions=200, no broadcast, no cache)",
        "shuffle_partitions": 200,
        "use_broadcast": False,
        "use_cache": False,
    },
    {
        "config_id": "B1_optimized_e2e",
        "description": "E2E Optimized (shuffle.partitions=4, broadcast(stations), Silver cache)",
        "shuffle_partitions": 4,
        "use_broadcast": True,
        "use_cache": True,
    },
]

FIELDNAMES = [
    "timestamp_utc",
    "config_id",
    "description",
    "snapshot",
    "warmup_runs",
    "measured_runs",
    "run_times_sec",
    "median_sec",
    "mean_sec",
    "stdev_sec",
    "cv_pct",
    "speedup_vs_baseline",
    "time_reduction_pct",
    "silver_bytes",
    "gold_bytes",
    "correctness_verified",
    "decision",
]


def _run_once(
    cfg: dict[str, Any],
    input_zip: Path,
    stations_csv: Path,
    work_dir: Path,
    log_dir: Path,
    tag: str,
) -> tuple[float, dict[str, Any], dict[str, Any]]:
    res = run_e2e_pipeline(
        input_zip=input_zip,
        stations_csv=stations_csv,
        output_dir=work_dir / cfg["config_id"],
        log_dir=log_dir,
        log_stem=f"bench_{cfg['config_id']}_{tag}",
        target_date="2024-01-15",
        env_name="sandbox",
        shuffle_partitions=cfg["shuffle_partitions"],
        use_broadcast=cfg["use_broadcast"],
        use_cache=cfg["use_cache"],
    )
    if res["exit_code"] != 0:
        raise RuntimeError(f"Benchmark run failed for {cfg['config_id']}: {res}")
    total_sec = float(res["summary"]["metrics"]["total_runtime_sec"])
    return total_sec, res["summary"]["metrics"], res["serving"]


def run_cp6_benchmark(
    runs: int = 3,
    output_csv: Path = DEFAULT_BENCHMARK_CSV,
    log_path: Path = DEFAULT_BENCHMARK_LOG,
) -> list[dict[str, Any]]:
    if runs < 3:
        raise ValueError(f"--runs must be >= 3 per Slide 20 protocol (got {runs})")

    configure_windows_spark_env()
    input_zip = resolve_latest_trips_zip()
    stations_csv = PROJECT_ROOT / "data" / "dim_stations" / "station_dimension.csv"

    log_lines: list[str] = [
        "========================================================================",
        "CITIBIKE-STATIONPULSE CHECKPOINT 6 FINAL BENCHMARK",
        f"Started UTC : {datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        f"Snapshot    : {input_zip.name} ({input_zip.stat().st_size:,} bytes)",
        f"Protocol    : 1 excluded warm-up + {runs} alternating rounds (no synthetic speedup)",
        "========================================================================",
    ]

    with tempfile.TemporaryDirectory(prefix="stationpulse_cp6_bench_") as tmp_str:
        tmp_root = Path(tmp_str)
        bench_logs = tmp_root / "logs"

        # Warm-up (1 excluded run per config) + correctness capture
        digests_by_cfg: dict[str, dict[str, Any]] = {}
        serving_by_cfg: dict[str, dict[str, Any]] = {}
        metrics_by_cfg: dict[str, dict[str, Any]] = {}

        log_lines.append("\n[WARM-UP] Excluded warm-up iterations:")
        for cfg in CONFIGS:
            t_warm, m_warm, srv_warm = _run_once(cfg, input_zip, stations_csv, tmp_root, bench_logs, "warmup")
            spark_chk = create_spark_session(f"CP6-Bench-Verify-{cfg['config_id']}", shuffle_partitions=4)
            try:
                digests_by_cfg[cfg["config_id"]] = _snapshot_medallion_state(
                    spark_chk,
                    tmp_root / cfg["config_id"] / "silver",
                    tmp_root / cfg["config_id"] / "gold",
                )
            finally:
                spark_chk.stop()
            serving_by_cfg[cfg["config_id"]] = srv_warm
            metrics_by_cfg[cfg["config_id"]] = m_warm
            msg = f"  Warm-up {cfg['config_id']:18s}: {t_warm:.4f}s (Silver={m_warm['accepted_rows']:,})"
            print(msg)
            log_lines.append(msg)

        # Verify logical equivalence before & after optimization
        base_id = CONFIGS[0]["config_id"]
        for cfg in CONFIGS[1:]:
            cid = cfg["config_id"]
            if digests_by_cfg[cid] != digests_by_cfg[base_id]:
                raise AssertionError(f"Logical output mismatch between {base_id} and {cid}!")
            if serving_by_cfg[cid] != serving_by_cfg[base_id]:
                raise AssertionError(f"Serving output mismatch between {base_id} and {cid}!")
        verify_msg = "[CORRECTNESS] PASS — Baseline and Optimized produce 100% identical Silver/Gold digests & Serving outputs."
        print(verify_msg)
        log_lines.append(verify_msg)

        # Alternating measured rounds
        times_by_cfg: dict[str, list[float]] = {c["config_id"]: [] for c in CONFIGS}
        log_lines.append(f"\n[MEASURE] {runs} alternating rounds:")
        for r_idx in range(runs):
            rotated = CONFIGS[r_idx % len(CONFIGS) :] + CONFIGS[: r_idx % len(CONFIGS)]
            order_str = " -> ".join(c["config_id"] for c in rotated)
            print(f"  Round {r_idx + 1}/{runs}: {order_str}")
            log_lines.append(f"  Round {r_idx + 1}/{runs}: {order_str}")
            for cfg in rotated:
                t_sec, _, _ = _run_once(cfg, input_zip, stations_csv, tmp_root, bench_logs, f"run{r_idx + 1}")
                times_by_cfg[cfg["config_id"]].append(round(t_sec, 4))
                line = f"    {cfg['config_id']:18s}: {t_sec:.4f}s"
                print(line)
                log_lines.append(line)

        ts_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        base_median = statistics.median(times_by_cfg[base_id])

        rows_out: list[dict[str, Any]] = []
        log_lines.append("\n[SUMMARY]")
        for cfg in CONFIGS:
            cid = cfg["config_id"]
            t_list = times_by_cfg[cid]
            med = round(statistics.median(t_list), 4)
            mean_v = round(statistics.mean(t_list), 4)
            stdev_v = round(statistics.stdev(t_list), 4) if len(t_list) > 1 else 0.0
            cv_pct = round((stdev_v / mean_v) * 100.0, 2) if mean_v > 0 else 0.0
            speedup = round(base_median / med, 2) if med > 0 else 0.0
            reduction_pct = round(((base_median - med) / base_median) * 100.0, 2) if base_median > 0 else 0.0

            if cid == base_id:
                decision = "BASELINE"
            elif speedup > 1.0:
                decision = "KEEP"
            else:
                decision = "REVERT_OR_REVIEW"

            m = metrics_by_cfg[cid]
            row = {
                "timestamp_utc": ts_now,
                "config_id": cid,
                "description": cfg["description"],
                "snapshot": "JC-202401",
                "warmup_runs": 1,
                "measured_runs": runs,
                "run_times_sec": str(t_list),
                "median_sec": med,
                "mean_sec": mean_v,
                "stdev_sec": stdev_v,
                "cv_pct": cv_pct,
                "speedup_vs_baseline": speedup,
                "time_reduction_pct": reduction_pct,
                "silver_bytes": m["silver_bytes"],
                "gold_bytes": m["gold_bytes"],
                "correctness_verified": "PASS",
                "decision": decision,
            }
            rows_out.append(row)
            s_line = (
                f"  {cid:18s} | runs={t_list} | median={med:.4f}s (CV={cv_pct:.2f}%) | "
                f"speedup={speedup:.2f}x ({reduction_pct:+.2f}%) | decision={decision}"
            )
            print(s_line)
            log_lines.append(s_line)

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows_out)

    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    print(f"[SAVED] {output_csv} & {log_path}")
    return rows_out


def main() -> None:
    parser = argparse.ArgumentParser(description="Checkpoint 6 Final End-to-End Benchmark")
    parser.add_argument("--runs", type=int, default=3, help="Measured alternating runs (>= 3)")
    parser.add_argument("--output-csv", type=Path, default=DEFAULT_BENCHMARK_CSV)
    parser.add_argument("--log-file", type=Path, default=DEFAULT_BENCHMARK_LOG)
    args = parser.parse_args()

    if args.runs < 3:
        parser.error("--runs must be >= 3")

    run_cp6_benchmark(runs=args.runs, output_csv=args.output_csv, log_path=args.log_file)


if __name__ == "__main__":
    main()
