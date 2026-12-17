"""Configuration manager for CitiBike-StationPulse pipeline.

Resolves settings with precedence: CLI Arguments > Environment Variables > Config File > Built-in Defaults.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import yaml
except ImportError:
    yaml = None  # type: ignore

logger = logging.getLogger("stationpulse.config")


@dataclass
class GBFSConfig:
    root_url: str = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"
    preferred_language: str = "en"
    required_feeds: List[str] = field(default_factory=lambda: ["station_information", "station_status"])


@dataclass
class TripConfig:
    base_url: str = "https://s3.amazonaws.com/tripdata"
    default_dataset: str = "jc"
    default_year: int = 2024
    default_month: int = 1


@dataclass
class E2EPipelineSettings:
    env: str = "local"
    mode: str = "batch"
    shuffle_partitions: int = 4
    coalesce_silver: int = 2
    use_broadcast: bool = True
    use_cache: bool = True
    serving_default_date: str = "2024-01-15"
    serving_top_n: int = 5


@dataclass
class PipelineConfig:
    raw_root: Path = Path("data/raw")
    snapshots_root: Path = Path("data/snapshots")
    silver_root: Path = Path("data/silver")
    gold_root: Path = Path("data/gold")
    stations_csv: Path = Path("data/dim_stations/station_dimension.csv")
    logs_root: Path = Path("logs")
    timeout_seconds: int = 30
    max_download_mb: int = 500
    max_retries: int = 3
    retry_backoff_factor: float = 2.0
    gbfs: GBFSConfig = field(default_factory=GBFSConfig)
    trips: TripConfig = field(default_factory=TripConfig)
    pipeline: E2EPipelineSettings = field(default_factory=E2EPipelineSettings)

    def validate(self) -> None:
        """Validate loaded configuration settings, raising ValueError on invalid values."""
        if self.pipeline.mode not in ("batch",):
            raise ValueError(
                f"Unsupported pipeline mode '{self.pipeline.mode}'. Current StationPulse release supports: ['batch']"
            )
        if self.pipeline.env not in ("local", "sandbox", "prod"):
            raise ValueError(
                f"Unsupported pipeline env '{self.pipeline.env}'. Allowed: ['local', 'sandbox', 'prod']"
            )
        if self.pipeline.shuffle_partitions < 1:
            raise ValueError(f"shuffle_partitions must be >= 1, got {self.pipeline.shuffle_partitions}")
        if self.pipeline.coalesce_silver < 1:
            raise ValueError(f"coalesce_silver must be >= 1, got {self.pipeline.coalesce_silver}")
        if self.pipeline.serving_top_n < 1:
            raise ValueError(f"serving_top_n must be >= 1, got {self.pipeline.serving_top_n}")
        if self.timeout_seconds <= 0:
            raise ValueError(f"timeout_seconds must be > 0, got {self.timeout_seconds}")

    @classmethod
    def load(cls, config_path: Optional[Path | str] = None) -> PipelineConfig:
        """Load configuration from file, falling back to env vars and defaults.

        Raises:
            FileNotFoundError: If an explicitly provided config file does not exist.
            ValueError: If an explicitly provided config file has invalid YAML syntax or invalid settings.
        """
        config = cls()

        # If explicit config_path is provided, it must exist
        explicit_mode = config_path is not None
        candidate_paths = (
            [Path(config_path)]
            if explicit_mode
            else [Path("config/project.yaml"), Path("config/project.example.yaml")]
        )

        found_yaml_path = None
        for p in candidate_paths:
            if p and p.is_file():
                found_yaml_path = p
                break

        if explicit_mode and not found_yaml_path:
            raise FileNotFoundError(f"Config file not found at explicitly requested path: {config_path}")

        if found_yaml_path:
            if yaml is None:
                logger.warning(
                    f"PyYAML is not installed. Skipping YAML config parsing from {found_yaml_path}."
                )
            else:
                try:
                    with open(found_yaml_path, "r", encoding="utf-8") as f:
                        raw_data = yaml.safe_load(f) or {}
                    if not isinstance(raw_data, dict):
                        raise ValueError("Top-level YAML configuration must be a mapping/object")
                except Exception as e:
                    msg = f"Failed to parse YAML configuration at {found_yaml_path}: {e}"
                    if explicit_mode:
                        raise ValueError(msg) from e
                    logger.warning(f"{msg}. Falling back to default configuration.")
                    raw_data = {}

                storage = raw_data.get("storage", {})
                if "raw_root" in storage and storage["raw_root"]:
                    config.raw_root = Path(storage["raw_root"])
                if "snapshots_root" in storage and storage["snapshots_root"]:
                    config.snapshots_root = Path(storage["snapshots_root"])
                if "silver_root" in storage and storage["silver_root"]:
                    config.silver_root = Path(storage["silver_root"])
                if "gold_root" in storage and storage["gold_root"]:
                    config.gold_root = Path(storage["gold_root"])
                if "stations_csv" in storage and storage["stations_csv"]:
                    config.stations_csv = Path(storage["stations_csv"])
                if "logs_root" in storage and storage["logs_root"]:
                    config.logs_root = Path(storage["logs_root"])

                network = raw_data.get("network", {})
                if "timeout_seconds" in network and network["timeout_seconds"] is not None:
                    config.timeout_seconds = int(network["timeout_seconds"])
                if "max_download_mb" in network and network["max_download_mb"] is not None:
                    config.max_download_mb = int(network["max_download_mb"])
                if "max_retries" in network and network["max_retries"] is not None:
                    config.max_retries = int(network["max_retries"])
                if "retry_backoff_factor" in network and network["retry_backoff_factor"] is not None:
                    config.retry_backoff_factor = float(network["retry_backoff_factor"])

                sources = raw_data.get("data_sources", {})
                gbfs = sources.get("gbfs", {})
                if "root_url" in gbfs and gbfs["root_url"]:
                    config.gbfs.root_url = str(gbfs["root_url"])
                if "preferred_language" in gbfs and gbfs["preferred_language"]:
                    config.gbfs.preferred_language = str(gbfs["preferred_language"])
                if "required_feeds" in gbfs and isinstance(gbfs["required_feeds"], list):
                    config.gbfs.required_feeds = list(gbfs["required_feeds"])

                trips = sources.get("trips", {})
                if "base_url" in trips and trips["base_url"]:
                    config.trips.base_url = str(trips["base_url"])
                if "default_dataset" in trips and trips["default_dataset"]:
                    config.trips.default_dataset = str(trips["default_dataset"])
                if "default_year" in trips and trips["default_year"] is not None:
                    config.trips.default_year = int(trips["default_year"])
                if "default_month" in trips and trips["default_month"] is not None:
                    config.trips.default_month = int(trips["default_month"])

                pipe_cfg = raw_data.get("pipeline", {})
                if isinstance(pipe_cfg, dict):
                    if "env" in pipe_cfg and pipe_cfg["env"]:
                        config.pipeline.env = str(pipe_cfg["env"])
                    if "mode" in pipe_cfg and pipe_cfg["mode"]:
                        config.pipeline.mode = str(pipe_cfg["mode"])
                    if "shuffle_partitions" in pipe_cfg and pipe_cfg["shuffle_partitions"] is not None:
                        config.pipeline.shuffle_partitions = int(pipe_cfg["shuffle_partitions"])
                    if "coalesce_silver" in pipe_cfg and pipe_cfg["coalesce_silver"] is not None:
                        config.pipeline.coalesce_silver = int(pipe_cfg["coalesce_silver"])
                    if "use_broadcast" in pipe_cfg and pipe_cfg["use_broadcast"] is not None:
                        config.pipeline.use_broadcast = bool(pipe_cfg["use_broadcast"])
                    if "use_cache" in pipe_cfg and pipe_cfg["use_cache"] is not None:
                        config.pipeline.use_cache = bool(pipe_cfg["use_cache"])
                    if "serving_default_date" in pipe_cfg and pipe_cfg["serving_default_date"]:
                        config.pipeline.serving_default_date = str(pipe_cfg["serving_default_date"])
                    if "serving_top_n" in pipe_cfg and pipe_cfg["serving_top_n"] is not None:
                        config.pipeline.serving_top_n = int(pipe_cfg["serving_top_n"])

        # Environment variable overrides
        if raw_env := os.getenv("STATIONPULSE_RAW_ROOT"):
            config.raw_root = Path(raw_env)
        if snap_env := os.getenv("STATIONPULSE_SNAPSHOTS_ROOT"):
            config.snapshots_root = Path(snap_env)
        if silver_env := os.getenv("STATIONPULSE_SILVER_ROOT"):
            config.silver_root = Path(silver_env)
        if gold_env := os.getenv("STATIONPULSE_GOLD_ROOT"):
            config.gold_root = Path(gold_env)
        if stations_env := os.getenv("STATIONPULSE_STATIONS_CSV"):
            config.stations_csv = Path(stations_env)
        if logs_env := os.getenv("STATIONPULSE_LOGS_ROOT"):
            config.logs_root = Path(logs_env)
        if timeout_env := os.getenv("STATIONPULSE_DOWNLOAD_TIMEOUT"):
            config.timeout_seconds = int(timeout_env)
        if max_mb_env := os.getenv("STATIONPULSE_MAX_DOWNLOAD_MB"):
            config.max_download_mb = int(max_mb_env)
        if gbfs_url_env := os.getenv("STATIONPULSE_GBFS_ROOT_URL"):
            config.gbfs.root_url = gbfs_url_env
        if trips_url_env := os.getenv("STATIONPULSE_TRIPDATA_BASE_URL"):
            config.trips.base_url = trips_url_env
        if env_name := os.getenv("STATIONPULSE_ENV"):
            config.pipeline.env = env_name
        if mode_name := os.getenv("STATIONPULSE_MODE"):
            config.pipeline.mode = mode_name

        config.validate()
        return config
