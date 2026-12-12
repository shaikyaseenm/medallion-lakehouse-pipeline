"""Silver layer: schema validation, standardization, deduplication, and quarantine routing."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Dict, List, Tuple

from medallion_lakehouse.bronze import load_bronze_records
from medallion_lakehouse.catalog import MetadataCatalog, utc_now_iso
from medallion_lakehouse.config import PipelineConfig, SourceConfig

logger = logging.getLogger(__name__)


@dataclass
class SilverTransformStats:
    """Metrics produced during Silver transformation for a source."""

    bronze_rows_read: int = 0
    valid_rows_before_dedup: int = 0
    silver_rows_written: int = 0
    deduplicated_rows_dropped: int = 0
    quarantined_rows: int = 0


def _parse_money(value: Any) -> float:
    cleaned = str(value).strip().replace("$", "").replace(",", "")
    if not cleaned:
        raise ValueError("Empty monetary amount")
    return round(float(cleaned), 2)


def _parse_positive_int(value: Any, field: str) -> int:
    num = int(float(str(value).strip()))
    if num <= 0:
        raise ValueError(f"{field} must be positive, got {num}")
    return num


def _parse_non_negative_float(value: Any, field: str) -> float:
    num = _parse_money(value)
    if num < 0:
        raise ValueError(f"{field} must be non-negative, got {num}")
    return num


def _parse_iso_ts(value: str, field: str) -> str:
    raw = value.strip()
    if not raw:
        raise ValueError(f"Missing timestamp in {field}")
    normalized = raw.replace("Z", "+00:00")
    datetime.fromisoformat(normalized)
    return raw


def _parse_iso_date(value: str, field: str) -> str:
    raw = value.strip()
    datetime.strptime(raw, "%Y-%m-%d")
    return raw


def _clean_properties(row: Dict[str, Any]) -> Dict[str, Any]:
    prop_id = str(row.get("property_id", "")).strip().upper()
    if not prop_id:
        raise ValueError("Missing primary key property_id")
    return {
        "property_id": prop_id,
        "property_name": " ".join(str(row.get("property_name", "")).split()),
        "market": " ".join(str(row.get("market", "")).split()).title(),
        "asset_class": str(row.get("asset_class", "")).strip().title(),
        "total_sqft": _parse_positive_int(row.get("total_sqft", ""), "total_sqft"),
        "updated_at": _parse_iso_ts(str(row.get("updated_at", "")), "updated_at"),
        "_batch_id": row.get("_batch_id", ""),
        "_source_file": row.get("_source_file", ""),
    }


def _clean_leases(row: Dict[str, Any]) -> Dict[str, Any]:
    lease_id = str(row.get("lease_id", "")).strip().upper()
    prop_id = str(row.get("property_id", "")).strip().upper()
    if not lease_id or not prop_id:
        raise ValueError("Missing lease_id or property_id")
    rent = _parse_non_negative_float(row.get("monthly_rent_usd", ""), "monthly_rent_usd")
    leased_sqft = _parse_positive_int(row.get("leased_sqft", ""), "leased_sqft")
    status = str(row.get("status", "")).strip().upper()
    if status not in {"ACTIVE", "EXPIRED", "TERMINATED", "PENDING"}:
        raise ValueError(f"Unsupported lease status: {status}")
    start_date = _parse_iso_date(str(row.get("start_date", "")), "start_date")
    end_date = _parse_iso_date(str(row.get("end_date", "")), "end_date")
    if end_date < start_date:
        raise ValueError("end_date cannot precede start_date")
    return {
        "lease_id": lease_id,
        "property_id": prop_id,
        "tenant_name": " ".join(str(row.get("tenant_name", "")).split()),
        "monthly_rent_usd": rent,
        "leased_sqft": leased_sqft,
        "status": status,
        "start_date": start_date,
        "end_date": end_date,
        "updated_at": _parse_iso_ts(str(row.get("updated_at", "")), "updated_at"),
        "_batch_id": row.get("_batch_id", ""),
        "_source_file": row.get("_source_file", ""),
    }


def _clean_work_orders(row: Dict[str, Any]) -> Dict[str, Any]:
    wo_id = str(row.get("work_order_id", "")).strip().upper()
    prop_id = str(row.get("property_id", "")).strip().upper()
    if not wo_id or not prop_id:
        raise ValueError("Missing work_order_id or property_id")
    created_at = _parse_iso_ts(str(row.get("created_at", "")), "created_at")
    completed_raw = str(row.get("completed_at", "")).strip()
    completed_at = _parse_iso_ts(completed_raw, "completed_at") if completed_raw else None
    cost_usd = _parse_non_negative_float(row.get("cost_usd", ""), "cost_usd")
    sla_hours = _parse_positive_int(row.get("sla_hours", ""), "sla_hours")
    return {
        "work_order_id": wo_id,
        "property_id": prop_id,
        "category": str(row.get("category", "")).strip().title(),
        "priority": str(row.get("priority", "")).strip().title(),
        "created_at": created_at,
        "completed_at": completed_at,
        "cost_usd": cost_usd,
        "sla_hours": sla_hours,
        "updated_at": _parse_iso_ts(str(row.get("updated_at", "")), "updated_at"),
        "_batch_id": row.get("_batch_id", ""),
        "_source_file": row.get("_source_file", ""),
    }


CLEANERS: Dict[str, Callable[[Dict[str, Any]], Dict[str, Any]]] = {
    "properties": _clean_properties,
    "leases": _clean_leases,
    "work_orders": _clean_work_orders,
}


def transform_source_to_silver(
    config: PipelineConfig,
    source: SourceConfig,
    catalog: MetadataCatalog,
) -> Tuple[List[Dict[str, Any]], SilverTransformStats]:
    """Validate, standardize, deduplicate Bronze rows and route invalid rows to Quarantine."""
    stats = SilverTransformStats()
    bronze_rows = load_bronze_records(config.bronze_dir, source.name)
    stats.bronze_rows_read = len(bronze_rows)

    cleaner = CLEANERS.get(source.name)
    if cleaner is None:
        raise ValueError(f"No Silver cleaner registered for source '{source.name}'")

    quarantined: List[Dict[str, Any]] = []
    dedup_map: Dict[str, Dict[str, Any]] = {}

    for row in bronze_rows:
        missing_cols = [col for col in source.required_columns if col not in row]
        if missing_cols:
            quarantined.append(
                {
                    "source": source.name,
                    "reason": f"Missing required columns: {missing_cols}",
                    "quarantined_at": utc_now_iso(),
                    "raw_record": row,
                }
            )
            continue

        try:
            cleaned = cleaner(row)
        except Exception as exc:
            quarantined.append(
                {
                    "source": source.name,
                    "reason": str(exc),
                    "quarantined_at": utc_now_iso(),
                    "raw_record": row,
                }
            )
            continue

        stats.valid_rows_before_dedup += 1
        pk_val = str(cleaned[source.primary_key])
        existing = dedup_map.get(pk_val)
        if existing is None:
            dedup_map[pk_val] = cleaned
        else:
            existing_wm = existing[source.watermark_column]
            new_wm = cleaned[source.watermark_column]
            if new_wm >= existing_wm:
                dedup_map[pk_val] = cleaned
            stats.deduplicated_rows_dropped += 1

    silver_records = sorted(dedup_map.values(), key=lambda r: str(r[source.primary_key]))
    stats.silver_rows_written = len(silver_records)
    stats.quarantined_rows = len(quarantined)

    config.silver_dir.mkdir(parents=True, exist_ok=True)
    silver_file = config.silver_dir / f"silver_{source.name}.jsonl"
    with silver_file.open("w", encoding="utf-8") as fh:
        for rec in silver_records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    config.quarantine_dir.mkdir(parents=True, exist_ok=True)
    quarantine_file = config.quarantine_dir / f"quarantine_{source.name}.jsonl"
    with quarantine_file.open("w", encoding="utf-8") as fh:
        for rec in quarantined:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")

    catalog.record_lineage(
        "bronze",
        f"bronze_{source.name}",
        "silver",
        f"silver_{source.name}",
        f"Schema validation, normalization, quarantine routing, dedup by {source.primary_key}",
    )
    if quarantined:
        catalog.record_lineage(
            "bronze",
            f"bronze_{source.name}",
            "quarantine",
            f"quarantine_{source.name}",
            "Invalid schema/domain records isolated with failure diagnostics",
        )

    logger.info(
        "Silver '%s': %d read -> %d valid (%d deduplicated, %d quarantined)",
        source.name,
        stats.bronze_rows_read,
        stats.silver_rows_written,
        stats.deduplicated_rows_dropped,
        stats.quarantined_rows,
    )
    return silver_records, stats
