from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field


class PipelineConfig(BaseModel):
    version: str = "1.0.0"
    worker_id: str = "agent-01"
    lease_seconds: int = 180
    heartbeat_seconds: int = 20
    max_job_attempts: int = 3
    max_jobs_per_run: int = 50
    max_scrolls_per_source: int = 12
    max_discovery_depth: int = 3
    max_new_sources_per_job: int = 15
    scroll_delay_min_sec: float = 2.0
    scroll_delay_max_sec: float = 4.5
    source_delay_min_sec: float = 6.0
    source_delay_max_sec: float = 12.0
    min_adapter_coverage_ratio: float = 0.25


class PathsConfig(BaseModel):
    db_path: str = "data/collector.db"
    evidence_dir: str = "data/evidence"
    export_dir: str = "output"
    log_dir: str = "logs"
    stop_file: str = "STOP"


class BrowserConfig(BaseModel):
    mode: Literal["persistent", "cdp"] = "persistent"
    profile_dir: str = "profiles/r123_agent_01"
    channel: str = "chrome"
    headless: bool = False
    cdp_url: str = ""
    viewport_width: int = 1280
    viewport_height: int = 900
    locale: str = "id-ID"
    timezone_id: str = "Asia/Jakarta"
    page_timeout_ms: int = 35000


class AccountIndexConfig(BaseModel):
    sha256_path: str = ""
    meta_path: str = ""
    max_collection_age_hours: float = 36.0
    max_handoff_age_hours: float = 24.0
    min_expected_rows: int = 1


class DiscoveryConfig(BaseModel):
    priority_regions: list[str] = Field(
        default_factory=lambda: [
            "Jabodetabek",
            "Bandung",
            "Surabaya",
            "Bali",
            "Semarang",
            "Yogyakarta",
            "Solo",
        ]
    )
    cities: list[str] = Field(
        default_factory=lambda: [
            "Jakarta",
            "Tangerang",
            "BSD",
            "Bintaro",
            "Bekasi",
            "Depok",
            "Bogor",
            "Bandung",
            "Surabaya",
            "Sidoarjo",
            "Malang",
            "Bali",
            "Denpasar",
            "Semarang",
            "Yogyakarta",
            "Solo",
            "Medan",
            "Makassar",
            "Batam",
            "Palembang",
            "Balikpapan",
            "Cirebon",
            "Purwokerto",
            "Karawang",
            "Cikarang",
        ]
    )


class AppConfig(BaseModel):
    pipeline: PipelineConfig = Field(default_factory=PipelineConfig)
    paths: PathsConfig = Field(default_factory=PathsConfig)
    browser: BrowserConfig = Field(default_factory=BrowserConfig)
    account_index: AccountIndexConfig = Field(default_factory=AccountIndexConfig)
    discovery: DiscoveryConfig = Field(default_factory=DiscoveryConfig)


def _load_dotenv_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def load_config(config_path: str | Path | None = None) -> AppConfig:
    _load_dotenv_file(Path(".env"))
    path = Path(config_path) if config_path else Path("config/config.yaml")
    raw: dict = {}
    if path.exists():
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}

    cfg = AppConfig.model_validate(raw)

    if env_db := os.environ.get("R123_DB_PATH"):
        cfg.paths.db_path = env_db
    if env_ev := os.environ.get("R123_EVIDENCE_DIR"):
        cfg.paths.evidence_dir = env_ev
    if env_out := os.environ.get("R123_EXPORT_DIR"):
        cfg.paths.export_dir = env_out
    if env_mode := os.environ.get("R123_BROWSER_MODE"):
        if env_mode in ("persistent", "cdp"):
            cfg.browser.mode = env_mode  # type: ignore[assignment]
    if env_cdp := os.environ.get("R123_CDP_URL"):
        cfg.browser.cdp_url = env_cdp
    if env_prof := os.environ.get("R123_PROFILE_DIR"):
        cfg.browser.profile_dir = env_prof
    if env_idx := os.environ.get("R123_INDEX_SHA256_PATH"):
        cfg.account_index.sha256_path = env_idx
    if env_meta := os.environ.get("R123_INDEX_META_PATH"):
        cfg.account_index.meta_path = env_meta

    return cfg
