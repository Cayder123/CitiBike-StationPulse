"""Structured Run Logging & Monitoring Utilities for Checkpoint 6 E2E Pipeline.

Records minimum operational telemetry required for Checkpoint 6:
- Run ID, UTC ISO-8601 timestamp, git commit, config & execution mode
- Input snapshot, row count, byte size, SHA-256 checksum
- Per-stage runtime, status, accepted/rejected counts, and Gold/Serving outputs
- Batch monitoring signals (job status, reject/error rate, data freshness)
- Strict redaction of credentials, tokens, passwords, and user home directories
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.common.logging_utils import sanitize_message
from src.common.manifest import get_git_commit_hash

_SENSITIVE_KEY_NAMES = {
    "token",
    "access_token",
    "apikey",
    "api_key",
    "secret",
    "password",
    "passwd",
    "signature",
    "sig",
    "auth",
    "authorization",
    "credential",
    "private_key",
}

_USER_HOME_PATTERN = re.compile(r"([A-Za-z]:[\\/]+Users[\\/]+)[^\\/]+", re.IGNORECASE)
_POSIX_HOME_PATTERN = re.compile(r"(/home/)[^/]+")


def sanitize_value(value: Any, mask_user_home: bool = True) -> Any:
    """Recursively sanitize strings, mappings, and sequences to remove secrets and personal paths."""
    if isinstance(value, Path):
        return sanitize_value(str(value), mask_user_home=mask_user_home)
    if isinstance(value, str):
        cleaned = sanitize_message(value)
        if mask_user_home:
            cleaned = _USER_HOME_PATTERN.sub(r"\1<USER>", cleaned)
            cleaned = _POSIX_HOME_PATTERN.sub(r"\1<USER>", cleaned)
        return cleaned
    if isinstance(value, dict):
        sanitized_dict: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if key_str.lower() in _SENSITIVE_KEY_NAMES:
                sanitized_dict[key_str] = "[REDACTED]"
            else:
                sanitized_dict[key_str] = sanitize_value(v, mask_user_home=mask_user_home)
        return sanitized_dict
    if isinstance(value, (list, tuple)):
        return [sanitize_value(item, mask_user_home=mask_user_home) for item in value]
    return value


def new_run_id(prefix: str = "e2e") -> str:
    """Generate a UTC timestamped run identifier."""
    now = datetime.now(timezone.utc)
    return f"{prefix}_{now.strftime('%Y%m%dT%H%M%S')}_{now.microsecond:06d}Z"


@dataclass
class RunLogger:
    """Tracks stage-by-stage execution metrics and emits sanitized structured logs."""

    run_id: str = field(default_factory=new_run_id)
    started_at_utc: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    git_commit: str | None = field(default_factory=get_git_commit_hash)
    mode: str = "batch"
    env: str = "local"
    config_info: dict[str, Any] = field(default_factory=dict)
    input_info: dict[str, Any] = field(default_factory=dict)
    stages: list[dict[str, Any]] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    monitoring: dict[str, Any] = field(default_factory=dict)
    status: str = "RUNNING"
    failed_stage: str | None = None
    error: dict[str, str] | None = None
    _t0: float = field(default_factory=time.perf_counter, repr=False)

    def record_stage(
        self,
        stage: str,
        status: str,
        duration_sec: float,
        details: dict[str, Any] | None = None,
    ) -> None:
        entry = {
            "stage": stage,
            "status": status,
            "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "duration_sec": round(duration_sec, 4),
            "details": sanitize_value(details or {}),
        }
        self.stages.append(entry)

    def mark_success(self) -> None:
        self.status = "SUCCESS"
        self.failed_stage = None
        self.error = None
        self.metrics["total_runtime_sec"] = round(time.perf_counter() - self._t0, 4)
        self.monitoring["job_status"] = "SUCCESS"
        self.monitoring["completed_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def mark_failed(self, stage: str, exc: BaseException | str) -> None:
        self.status = "FAILED"
        self.failed_stage = stage
        err_type = type(exc).__name__ if isinstance(exc, BaseException) else "PipelineError"
        err_msg = str(exc)
        self.error = {
            "type": err_type,
            "message": sanitize_value(err_msg),
        }
        self.metrics["total_runtime_sec"] = round(time.perf_counter() - self._t0, 4)
        self.monitoring["job_status"] = "FAILED"
        self.monitoring["completed_at_utc"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def to_sanitized_dict(self) -> dict[str, Any]:
        payload = {
            "run_id": self.run_id,
            "started_at_utc": self.started_at_utc,
            "git_commit": self.git_commit,
            "mode": self.mode,
            "env": self.env,
            "config": self.config_info,
            "input": self.input_info,
            "stages": self.stages,
            "metrics": self.metrics,
            "monitoring": self.monitoring,
            "status": self.status,
            "failed_stage": self.failed_stage,
            "error": self.error,
        }
        return sanitize_value(payload)

    def format_text_summary(self) -> str:
        data = self.to_sanitized_dict()
        lines = [
            "========================================================================",
            f"CITIBIKE-STATIONPULSE E2E PIPELINE LOG | RUN_ID: {data['run_id']}",
            "========================================================================",
            f"Timestamp (UTC) : {data['started_at_utc']}",
            f"Git Commit      : {data['git_commit']}",
            f"Mode / Env      : {data['mode']} / {data['env']}",
            f"Status          : {data['status']}" + (f" (failed_stage={data['failed_stage']})" if data["failed_stage"] else ""),
            f"Config          : {json.dumps(data['config'], ensure_ascii=False)}",
            f"Input           : {json.dumps(data['input'], ensure_ascii=False)}",
            "",
            "--- STAGES ---",
        ]
        for st in data["stages"]:
            lines.append(
                f"[{st['timestamp_utc']}] [{st['status']:7s}] stage={st['stage']:15s} "
                f"duration={st['duration_sec']:.4f}s details={json.dumps(st['details'], ensure_ascii=False)}"
            )
        lines.extend(
            [
                "",
                "--- METRICS ---",
                json.dumps(data["metrics"], indent=2, ensure_ascii=False),
                "",
                "--- MONITORING ---",
                json.dumps(data["monitoring"], indent=2, ensure_ascii=False),
            ]
        )
        if data["error"]:
            lines.extend(["", "--- ERROR ---", json.dumps(data["error"], indent=2, ensure_ascii=False)])
        return "\n".join(lines) + "\n"

    def write_logs(self, log_dir: Path, stem: str | None = None) -> tuple[Path, Path]:
        """Persist sanitized JSON and human-readable .log files under log_dir."""
        log_dir.mkdir(parents=True, exist_ok=True)
        base_name = stem or self.run_id
        json_path = log_dir / f"{base_name}.json"
        text_path = log_dir / f"{base_name}.log"

        sanitized = self.to_sanitized_dict()
        json_path.write_text(json.dumps(sanitized, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        text_path.write_text(self.format_text_summary(), encoding="utf-8")
        return json_path, text_path
