"""YAML configuration loader with environment variable overrides."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

import yaml


class PipelineConfigError(ValueError):
    """Raised when pipeline configuration is missing or invalid."""


@dataclass(frozen=True)
class SourceConfig:
    """Configuration for a single landing source."""

    name: str
    file_glob: str
    primary_key: str
    watermark_column: str
    required_columns: List[str]


@dataclass(frozen=True)
class PipelineConfig:
    """Typed pipeline configuration resolved relative to project root."""

    name: str
    landing_dir: Path
    bronze_dir: Path
    silver_dir: Path
    quarantine_dir: Path
    gold_dir: Path
    catalog_db: Path
    warehouse_db: Path
    ingest_date: str
    sources: Dict[str, SourceConfig]


def _resolve_path(raw: str, base_dir: Path) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(config_path: str | Path, base_dir: Path | None = None) -> PipelineConfig:
    """Load pipeline YAML config and apply optional MEDALLION_* env overrides."""
    cfg_file = Path(config_path).resolve()
    if not cfg_file.exists():
        raise PipelineConfigError(f"Configuration file not found: {cfg_file}")

    with cfg_file.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    if "pipeline" not in raw or "sources" not in raw:
        raise PipelineConfigError("Config must contain top-level 'pipeline' and 'sources' blocks.")

    root = base_dir.resolve() if base_dir else cfg_file.parent.parent
    p_raw = raw["pipeline"]

    ingest_date = os.getenv("MEDALLION_INGEST_DATE", str(p_raw.get("ingest_date", "2026-02-01")))
    landing_raw = os.getenv("MEDALLION_LANDING_DIR", p_raw["landing_dir"])
    bronze_raw = os.getenv("MEDALLION_BRONZE_DIR", p_raw["bronze_dir"])
    silver_raw = os.getenv("MEDALLION_SILVER_DIR", p_raw["silver_dir"])
    quarantine_raw = os.getenv("MEDALLION_QUARANTINE_DIR", p_raw["quarantine_dir"])
    gold_raw = os.getenv("MEDALLION_GOLD_DIR", p_raw["gold_dir"])
    catalog_raw = os.getenv("MEDALLION_CATALOG_DB", p_raw["catalog_db"])
    warehouse_raw = os.getenv("MEDALLION_WAREHOUSE_DB", p_raw["warehouse_db"])

    sources: Dict[str, SourceConfig] = {}
    for src_name, src_dict in raw["sources"].items():
        sources[src_name] = SourceConfig(
            name=src_name,
            file_glob=src_dict.get("file_glob", "*.csv"),
            primary_key=src_dict["primary_key"],
            watermark_column=src_dict.get("watermark_column", "updated_at"),
            required_columns=list(src_dict.get("required_columns", [])),
        )

    return PipelineConfig(
        name=p_raw.get("name", "medallion-lakehouse"),
        landing_dir=_resolve_path(landing_raw, root),
        bronze_dir=_resolve_path(bronze_raw, root),
        silver_dir=_resolve_path(silver_raw, root),
        quarantine_dir=_resolve_path(quarantine_raw, root),
        gold_dir=_resolve_path(gold_raw, root),
        catalog_db=_resolve_path(catalog_raw, root),
        warehouse_db=_resolve_path(warehouse_raw, root),
        ingest_date=ingest_date,
        sources=sources,
    )
