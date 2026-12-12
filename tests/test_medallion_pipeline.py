"""End-to-end and unit tests for the CRE Medallion Lakehouse Pipeline."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import yaml

from medallion_lakehouse.catalog import MetadataCatalog
from medallion_lakehouse.cli import execute_pipeline, main
from medallion_lakehouse.config import PipelineConfigError, load_config


def _write_test_config(tmp_path: Path, sample_root: Path) -> Path:
    cfg = {
        "pipeline": {
            "name": "test-medallion",
            "landing_dir": str(sample_root),
            "bronze_dir": str(tmp_path / "bronze"),
            "silver_dir": str(tmp_path / "silver"),
            "quarantine_dir": str(tmp_path / "quarantine"),
            "gold_dir": str(tmp_path / "gold"),
            "catalog_db": str(tmp_path / "catalog.db"),
            "warehouse_db": str(tmp_path / "warehouse.db"),
            "ingest_date": "2026-02-01",
        },
        "sources": {
            "properties": {
                "file_glob": "*.csv",
                "primary_key": "property_id",
                "watermark_column": "updated_at",
                "required_columns": [
                    "property_id",
                    "property_name",
                    "market",
                    "asset_class",
                    "total_sqft",
                    "updated_at",
                ],
            },
            "leases": {
                "file_glob": "*.csv",
                "primary_key": "lease_id",
                "watermark_column": "updated_at",
                "required_columns": [
                    "lease_id",
                    "property_id",
                    "tenant_name",
                    "monthly_rent_usd",
                    "leased_sqft",
                    "status",
                    "start_date",
                    "end_date",
                    "updated_at",
                ],
            },
            "work_orders": {
                "file_glob": "*.csv",
                "primary_key": "work_order_id",
                "watermark_column": "updated_at",
                "required_columns": [
                    "work_order_id",
                    "property_id",
                    "category",
                    "priority",
                    "created_at",
                    "completed_at",
                    "cost_usd",
                    "sla_hours",
                    "updated_at",
                ],
            },
        },
    }
    cfg_path = tmp_path / "pipeline.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return cfg_path


def test_full_pipeline_dedup_quarantine_and_gold_marts(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    cfg_path = _write_test_config(tmp_path, repo_root / "data" / "sample" / "landing")
    config = load_config(cfg_path, base_dir=tmp_path)

    summary = execute_pipeline(config, backfill=False)
    assert summary.files_scanned == 6
    assert summary.files_ingested == 6
    assert summary.files_skipped == 0
    assert summary.bronze_rows == 29
    assert summary.silver_rows == 20  # 5 properties + 8 leases + 7 work orders
    assert summary.deduplicated_rows == 5  # PROP-102, PROP-103, LSE-201, LSE-203, WO-303
    assert summary.quarantined_rows == 4  # 2 properties + 1 lease + 1 work order

    # Verify quarantine details
    q_props = [
        json.loads(line)
        for line in (config.quarantine_dir / "quarantine_properties.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip()
    ]
    assert len(q_props) == 2

    # Verify Silver kept the latest PROP-103 sqft (185000) and PROP-102 sqft (250000)
    conn = sqlite3.connect(config.warehouse_db)
    conn.row_factory = sqlite3.Row
    try:
        prop103 = conn.execute(
            "SELECT total_sqft FROM silver_properties WHERE property_id = 'PROP-103'"
        ).fetchone()
        assert prop103["total_sqft"] == 185000

        occ_rows = conn.execute("SELECT * FROM gold_property_occupancy").fetchall()
        assert len(occ_rows) == 5
        prop101 = [r for r in occ_rows if r["property_id"] == "PROP-101"][0]
        # PROP-101 has LSE-201 (45000 sqft, $25500) + LSE-202 (35000 sqft, $19800) = 80000 / 120000
        assert prop101["leased_sqft"] == 80000
        assert prop101["occupancy_pct"] == 66.67
        assert prop101["monthly_rent_usd"] == 45300.0

        sla_rows = conn.execute("SELECT * FROM gold_facilities_sla").fetchall()
        assert len(sla_rows) == 5
    finally:
        conn.close()

    # Verify lineage edges recorded
    catalog = MetadataCatalog(config.catalog_db)
    edges = catalog.list_lineage()
    assert len(edges) >= 10


def test_incremental_skip_and_backfill_reprocess(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    cfg_path = _write_test_config(tmp_path, repo_root / "data" / "sample" / "landing")
    config = load_config(cfg_path, base_dir=tmp_path)

    first = execute_pipeline(config, backfill=False)
    assert first.files_ingested == 6

    second = execute_pipeline(config, backfill=False)
    assert second.files_ingested == 0
    assert second.files_skipped == 6
    assert second.bronze_rows == 0
    assert second.silver_rows == 20

    backfill = execute_pipeline(config, backfill=True)
    assert backfill.files_ingested == 6
    assert backfill.files_skipped == 0
    assert backfill.bronze_rows == 29
    assert backfill.silver_rows == 20


def test_invalid_config_raises_error(tmp_path: Path) -> None:
    with pytest.raises(PipelineConfigError):
        load_config(tmp_path / "does_not_exist.yaml")


def test_cli_run_status_and_lineage(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    cfg_path = _write_test_config(tmp_path, repo_root / "data" / "sample" / "landing")
    assert main(["run", "--config", str(cfg_path)]) == 0
    assert main(["status", "--config", str(cfg_path)]) == 0
    assert main(["inspect-lineage", "--config", str(cfg_path)]) == 0
