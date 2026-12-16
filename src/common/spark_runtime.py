"""Shared Windows/Spark bootstrap and storage measurement helpers for StationPulse."""

from __future__ import annotations

import glob
import os
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Iterable

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def configure_windows_spark_env() -> None:
    """Configure UTF-8 console output, PySpark Python executable, JAVA_HOME, and HADOOP_HOME."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    if "JAVA_HOME" not in os.environ:
        candidate_roots = [
            Path(r"C:\Program Files\Eclipse Adoptium"),
            Path(r"C:\Program Files\Java"),
            Path(os.environ.get("USERPROFILE", "")) / "jdk-21",
        ]
        for root in candidate_roots:
            if not root.exists():
                continue
            if (root / "bin" / "java.exe").exists():
                jdk_home = root
            else:
                subdirs = sorted(
                    [d for d in root.iterdir() if d.is_dir() and (d / "bin" / "java.exe").exists()],
                    reverse=True,
                )
                jdk_home = subdirs[0] if subdirs else None
            if jdk_home is not None:
                os.environ["JAVA_HOME"] = str(jdk_home)
                bin_dir = str(jdk_home / "bin")
                if bin_dir not in os.environ.get("PATH", ""):
                    os.environ["PATH"] = f"{bin_dir};{os.environ.get('PATH', '')}"
                break

    if "HADOOP_HOME" not in os.environ:
        for candidate in (Path(r"C:\hadoop"), Path(r"D:\hadoop")):
            if (candidate / "bin" / "winutils.exe").exists():
                os.environ["HADOOP_HOME"] = str(candidate)
                os.environ["hadoop.home.dir"] = str(candidate)
                bin_dir = str(candidate / "bin")
                if bin_dir not in os.environ.get("PATH", ""):
                    os.environ["PATH"] = f"{bin_dir};{os.environ.get('PATH', '')}"
                break


def create_spark_session(
    app_name: str,
    shuffle_partitions: int = 4,
    enable_aqe: bool = True,
    timezone: str = "America/New_York",
):
    """Create a local SparkSession with consistent StationPulse defaults."""
    configure_windows_spark_env()
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.session.timeZone", timezone)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true" if enable_aqe else "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def resolve_latest_trips_zip(raw_dir: Path | None = None) -> Path:
    """Locate the most recent raw JC-202401 trip archive without modifying Bronze storage."""
    base = raw_dir or (PROJECT_ROOT / "data" / "raw" / "citibike_trips")
    pattern = str(base / "ingest_date=*" / "run_*" / "JC-202401-citibike-tripdata.csv.zip")
    matches = glob.glob(pattern)
    if not matches:
        raise FileNotFoundError(
            f"Raw trip archive not found matching {pattern}. Run src/ingest_trips.py first."
        )
    latest = max(matches, key=lambda p: (os.path.getmtime(p), p))
    return Path(latest)


def extract_zip_csv(zip_path: Path) -> tuple[tempfile.TemporaryDirectory, Path]:
    """Safely extract the single CSV file from a raw trip ZIP into a temporary directory."""
    if not zip_path.is_file():
        raise FileNotFoundError(f"ZIP file not found: {zip_path}")

    temp_dir = tempfile.TemporaryDirectory(prefix="stationpulse_cp5_")
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            csv_members = [
                name
                for name in zf.namelist()
                if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")
            ]
            if len(csv_members) != 1:
                raise ValueError(
                    f"Expected exactly 1 CSV in {zip_path.name}, found {len(csv_members)}: {csv_members}"
                )
            member = csv_members[0]
            if Path(member).name != member or ".." in Path(member).parts:
                raise ValueError(f"Unsafe ZIP member path detected: {member}")

            dest_csv = Path(temp_dir.name) / Path(member).name
            with zf.open(member) as src, dest_csv.open("wb") as dst:
                while chunk := src.read(1024 * 1024):
                    dst.write(chunk)
    except Exception:
        temp_dir.cleanup()
        raise

    return temp_dir, dest_csv


def measure_data_files(directory: Path, extensions: Iterable[str] = (".parquet", ".csv")) -> dict[str, int | float]:
    """Count actual data files and total bytes on disk, ignoring _SUCCESS and .crc files."""
    if not directory.exists():
        return {"file_count": 0, "total_bytes": 0, "avg_file_bytes": 0.0}

    ext_tuple = tuple(e.lower() for e in extensions)
    files = [
        p
        for p in directory.rglob("*")
        if p.is_file()
        and p.name != "_SUCCESS"
        and not p.name.endswith(".crc")
        and p.name.lower().endswith(ext_tuple)
    ]
    total_bytes = sum(p.stat().st_size for p in files)
    file_count = len(files)
    avg_bytes = round(total_bytes / file_count, 2) if file_count else 0.0
    return {
        "file_count": file_count,
        "total_bytes": total_bytes,
        "avg_file_bytes": avg_bytes,
    }
