"""CLI orchestration entrypoint for the Medallion Lakehouse Pipeline."""

from __future__ import annotations

import argparse
import logging
import sqlite3
import uuid
from dataclasses import dataclass
from typing import Dict

from tabulate import tabulate

from medallion_lakehouse.bronze import ingest_source_to_bronze
from medallion_lakehouse.catalog import MetadataCatalog
from medallion_lakehouse.config import PipelineConfig, load_config
from medallion_lakehouse.gold import build_gold_marts
from medallion_lakehouse.silver import transform_source_to_silver


@dataclass
class RunSummary:
    """End-to-end pipeline execution summary."""

    batch_id: str
    mode: str
    files_scanned: int
    files_ingested: int
    files_skipped: int
    bronze_rows: int
    silver_rows: int
    deduplicated_rows: int
    quarantined_rows: int
    gold_counts: Dict[str, int]


def execute_pipeline(config: PipelineConfig, backfill: bool = False) -> RunSummary:
    """Execute Bronze -> Silver -> Gold layers with metadata tracking."""
    batch_id = f"batch-{uuid.uuid4().hex[:10]}"
    mode = "backfill" if backfill else "incremental"
    catalog = MetadataCatalog(config.catalog_db)
    catalog.start_run(batch_id, mode)

    files_scanned = 0
    files_ingested = 0
    files_skipped = 0
    bronze_rows = 0
    silver_rows = 0
    dedup_rows = 0
    quarantined_rows = 0

    try:
        for source in config.sources.values():
            b_stats = ingest_source_to_bronze(config, source, catalog, batch_id, backfill=backfill)
            files_scanned += b_stats.files_scanned
            files_ingested += b_stats.files_ingested
            files_skipped += b_stats.files_skipped
            bronze_rows += b_stats.rows_ingested

            _, s_stats = transform_source_to_silver(config, source, catalog)
            silver_rows += s_stats.silver_rows_written
            dedup_rows += s_stats.deduplicated_rows_dropped
            quarantined_rows += s_stats.quarantined_rows

        gold_counts = build_gold_marts(config, catalog)
        total_gold = sum(gold_counts.values())
        catalog.finish_run(
            batch_id=batch_id,
            status="SUCCESS",
            bronze_rows=bronze_rows,
            silver_rows=silver_rows,
            quarantined_rows=quarantined_rows,
            gold_rows=total_gold,
        )
    except Exception as exc:
        catalog.finish_run(batch_id=batch_id, status="FAILED", error_message=str(exc))
        raise

    return RunSummary(
        batch_id=batch_id,
        mode=mode,
        files_scanned=files_scanned,
        files_ingested=files_ingested,
        files_skipped=files_skipped,
        bronze_rows=bronze_rows,
        silver_rows=silver_rows,
        deduplicated_rows=dedup_rows,
        quarantined_rows=quarantined_rows,
        gold_counts=gold_counts,
    )


def _print_gold_preview(config: PipelineConfig) -> None:
    if not config.warehouse_db.exists():
        print("Warehouse database not initialized yet.")
        return
    conn = sqlite3.connect(config.warehouse_db)
    conn.row_factory = sqlite3.Row
    try:
        for tbl in (
            "gold_property_occupancy",
            "gold_market_revenue_summary",
            "gold_facilities_sla",
        ):
            rows = [dict(r) for r in conn.execute(f"SELECT * FROM {tbl}").fetchall()]
            print(f"\n=== {tbl} ({len(rows)} rows) ===")
            if rows:
                print(tabulate(rows, headers="keys", tablefmt="github"))
    finally:
        conn.close()


def build_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser."""
    parser = argparse.ArgumentParser(description="CRE Medallion Lakehouse CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    for cmd in ("run", "backfill", "status", "inspect-lineage"):
        p = sub.add_parser(cmd)
        p.add_argument("--config", default="config/pipeline.yaml", help="Path to YAML config.")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI main function."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    args = build_parser().parse_args(argv)
    config = load_config(args.config)

    if args.command in {"run", "backfill"}:
        summary = execute_pipeline(config, backfill=(args.command == "backfill"))
        print(
            f"Run {summary.batch_id} ({summary.mode}) complete: "
            f"scanned={summary.files_scanned}, ingested={summary.files_ingested}, "
            f"skipped={summary.files_skipped}, bronze_rows={summary.bronze_rows}, "
            f"silver_rows={summary.silver_rows}, deduplicated={summary.deduplicated_rows}, "
            f"quarantined={summary.quarantined_rows}, gold_marts={summary.gold_counts}"
        )
        _print_gold_preview(config)
        return 0

    catalog = MetadataCatalog(config.catalog_db)
    if args.command == "status":
        runs = catalog.list_runs()
        print("=== Pipeline Run History ===")
        print(tabulate(runs, headers="keys", tablefmt="github") if runs else "No runs recorded.")
        _print_gold_preview(config)
        return 0

    if args.command == "inspect-lineage":
        edges = catalog.list_lineage()
        print("=== Dataset Lineage Graph ===")
        if edges:
            print(tabulate(edges, headers="keys", tablefmt="github"))
        else:
            print("No lineage recorded.")
        return 0

    return 1
