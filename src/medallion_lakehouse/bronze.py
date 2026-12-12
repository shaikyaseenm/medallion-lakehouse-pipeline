"""Bronze layer: incremental landing-to-bronze ingestion with metadata enrichment."""

from __future__ import annotations

import csv
import hashlib
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

from medallion_lakehouse.catalog import MetadataCatalog, utc_now_iso
from medallion_lakehouse.config import PipelineConfig, SourceConfig

logger = logging.getLogger(__name__)


@dataclass
class BronzeIngestionStats:
    """Summary of Bronze ingestion for one run."""

    files_scanned: int = 0
    files_ingested: int = 0
    files_skipped: int = 0
    rows_ingested: int = 0


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _record_hash(record: Dict[str, str]) -> str:
    payload = json.dumps(record, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def ingest_source_to_bronze(
    config: PipelineConfig,
    source: SourceConfig,
    catalog: MetadataCatalog,
    batch_id: str,
    backfill: bool = False,
) -> BronzeIngestionStats:
    """Scan landing CSVs for a source and append uncheckpointed files to Bronze JSONL."""
    stats = BronzeIngestionStats()
    src_landing_dir = config.landing_dir / source.name
    if not src_landing_dir.exists():
        logger.warning(
            "Landing directory missing for source '%s': %s", source.name, src_landing_dir
        )
        return stats

    partition_dir = (
        config.bronze_dir / f"source={source.name}" / f"ingest_date={config.ingest_date}"
    )
    partition_dir.mkdir(parents=True, exist_ok=True)
    if backfill and (partition_dir / f"{source.name}.jsonl").exists():
        (partition_dir / f"{source.name}.jsonl").unlink()

    files = sorted(src_landing_dir.glob(source.file_glob))
    out_file = partition_dir / f"{source.name}.jsonl"

    for csv_path in files:
        stats.files_scanned += 1
        sha = _file_sha256(csv_path)
        if not backfill and catalog.is_file_processed(source.name, csv_path.name, sha):
            stats.files_skipped += 1
            logger.info("Skipping already-checkpointed file: %s/%s", source.name, csv_path.name)
            continue

        ingested_at = utc_now_iso()
        rows_written = 0
        with (
            csv_path.open("r", encoding="utf-8", newline="") as in_fh,
            out_file.open("a", encoding="utf-8") as out_fh,
        ):
            reader = csv.DictReader(in_fh)
            for row_num, raw_row in enumerate(reader, start=1):
                clean_raw = {k: (v if v is not None else "") for k, v in raw_row.items()}
                enriched = {
                    **clean_raw,
                    "_source_name": source.name,
                    "_source_file": csv_path.name,
                    "_source_row_num": row_num,
                    "_batch_id": batch_id,
                    "_ingested_at": ingested_at,
                    "_record_hash": _record_hash(clean_raw),
                }
                out_fh.write(json.dumps(enriched, ensure_ascii=False) + "\n")
                rows_written += 1

        catalog.record_processed_file(source.name, csv_path.name, sha, rows_written, batch_id)
        catalog.record_lineage(
            "landing",
            f"landing/{source.name}",
            "bronze",
            f"bronze_{source.name}",
            "Incremental CSV capture with SHA-256 file watermark and audit metadata",
        )
        stats.files_ingested += 1
        stats.rows_ingested += rows_written
        logger.info("Ingested %d rows from %s into %s", rows_written, csv_path.name, out_file)

    return stats


def load_bronze_records(bronze_dir: Path, source_name: str) -> List[Dict]:
    """Read all Bronze JSONL partitions for a given source."""
    source_root = bronze_dir / f"source={source_name}"
    if not source_root.exists():
        return []

    records: List[Dict] = []
    for jsonl_path in sorted(source_root.rglob("*.jsonl")):
        with jsonl_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return records
