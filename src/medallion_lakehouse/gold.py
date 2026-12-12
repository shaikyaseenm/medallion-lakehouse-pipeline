"""Gold layer: SQLite analytical marts using SQL CTEs, window functions, and CSV exports."""

from __future__ import annotations

import csv
import json
import logging
import sqlite3
from pathlib import Path
from typing import Any, Dict, List

from medallion_lakehouse.catalog import MetadataCatalog
from medallion_lakehouse.config import PipelineConfig

logger = logging.getLogger(__name__)


SILVER_DDL = """
DROP TABLE IF EXISTS silver_properties;
DROP TABLE IF EXISTS silver_leases;
DROP TABLE IF EXISTS silver_work_orders;
DROP TABLE IF EXISTS gold_property_occupancy;
DROP TABLE IF EXISTS gold_market_revenue_summary;
DROP TABLE IF EXISTS gold_facilities_sla;

CREATE TABLE silver_properties (
    property_id TEXT PRIMARY KEY,
    property_name TEXT NOT NULL,
    market TEXT NOT NULL,
    asset_class TEXT NOT NULL,
    total_sqft INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE silver_leases (
    lease_id TEXT PRIMARY KEY,
    property_id TEXT NOT NULL,
    tenant_name TEXT NOT NULL,
    monthly_rent_usd REAL NOT NULL,
    leased_sqft INTEGER NOT NULL,
    status TEXT NOT NULL,
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE silver_work_orders (
    work_order_id TEXT PRIMARY KEY,
    property_id TEXT NOT NULL,
    category TEXT NOT NULL,
    priority TEXT NOT NULL,
    created_at TEXT NOT NULL,
    completed_at TEXT,
    cost_usd REAL NOT NULL,
    sla_hours INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
"""


GOLD_SQL = """
CREATE TABLE gold_property_occupancy AS
WITH active_leases AS (
    SELECT
        property_id,
        COUNT(*) AS active_lease_count,
        SUM(leased_sqft) AS leased_sqft,
        ROUND(SUM(monthly_rent_usd), 2) AS monthly_rent_usd
    FROM silver_leases
    WHERE status = 'ACTIVE'
    GROUP BY property_id
)
SELECT
    p.property_id,
    p.property_name,
    p.market,
    p.asset_class,
    p.total_sqft,
    COALESCE(a.active_lease_count, 0) AS active_lease_count,
    COALESCE(a.leased_sqft, 0) AS leased_sqft,
    ROUND(COALESCE(a.leased_sqft, 0) * 100.0 / p.total_sqft, 2) AS occupancy_pct,
    COALESCE(a.monthly_rent_usd, 0.0) AS monthly_rent_usd,
    RANK() OVER (
        PARTITION BY p.market
        ORDER BY COALESCE(a.monthly_rent_usd, 0.0) DESC
    ) AS market_revenue_rank
FROM silver_properties p
LEFT JOIN active_leases a ON p.property_id = a.property_id
ORDER BY p.property_id;

CREATE TABLE gold_market_revenue_summary AS
SELECT
    market,
    COUNT(DISTINCT property_id) AS property_count,
    SUM(total_sqft) AS total_sqft,
    SUM(leased_sqft) AS total_leased_sqft,
    ROUND(SUM(leased_sqft) * 100.0 / SUM(total_sqft), 2) AS market_occupancy_pct,
    ROUND(SUM(monthly_rent_usd), 2) AS total_monthly_rent_usd,
    ROUND(SUM(monthly_rent_usd) * 12.0, 2) AS annualized_rent_usd
FROM gold_property_occupancy
GROUP BY market
ORDER BY total_monthly_rent_usd DESC;

CREATE TABLE gold_facilities_sla AS
WITH wo_durations AS (
    SELECT
        w.work_order_id,
        w.property_id,
        p.market,
        w.category,
        w.priority,
        w.cost_usd,
        w.sla_hours,
        CASE
            WHEN w.completed_at IS NOT NULL THEN
                ROUND((julianday(w.completed_at) - julianday(w.created_at)) * 24.0, 2)
            ELSE NULL
        END AS resolution_hours
    FROM silver_work_orders w
    LEFT JOIN silver_properties p ON w.property_id = p.property_id
)
SELECT
    property_id,
    COALESCE(market, 'Unknown') AS market,
    COUNT(*) AS total_work_orders,
    SUM(CASE WHEN resolution_hours IS NOT NULL THEN 1 ELSE 0 END) AS completed_orders,
    SUM(
        CASE WHEN resolution_hours IS NOT NULL AND resolution_hours <= sla_hours
        THEN 1 ELSE 0 END
    ) AS within_sla_orders,
    ROUND(
        SUM(
            CASE WHEN resolution_hours IS NOT NULL AND resolution_hours <= sla_hours
            THEN 1 ELSE 0 END
        ) * 100.0 /
        NULLIF(SUM(CASE WHEN resolution_hours IS NOT NULL THEN 1 ELSE 0 END), 0),
        2
    ) AS sla_compliance_pct,
    ROUND(AVG(resolution_hours), 2) AS avg_resolution_hours,
    ROUND(SUM(cost_usd), 2) AS total_maintenance_cost_usd
FROM wo_durations
GROUP BY property_id, market
ORDER BY property_id;
"""


def _read_silver_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    rows: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def _export_table_to_csv(conn: sqlite3.Connection, table_name: str, out_dir: Path) -> int:
    rows = conn.execute(f"SELECT * FROM {table_name}").fetchall()
    out_file = out_dir / f"{table_name}.csv"
    if not rows:
        out_file.write_text("", encoding="utf-8")
        return 0
    headers = list(rows[0].keys())
    with out_file.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            writer.writerow([row[h] for h in headers])
    return len(rows)


def build_gold_marts(config: PipelineConfig, catalog: MetadataCatalog) -> Dict[str, int]:
    """Load Silver datasets into SQLite, compute Gold marts via SQL, and export CSVs."""
    config.warehouse_db.parent.mkdir(parents=True, exist_ok=True)
    config.gold_dir.mkdir(parents=True, exist_ok=True)

    props = _read_silver_jsonl(config.silver_dir / "silver_properties.jsonl")
    leases = _read_silver_jsonl(config.silver_dir / "silver_leases.jsonl")
    work_orders = _read_silver_jsonl(config.silver_dir / "silver_work_orders.jsonl")

    conn = sqlite3.connect(config.warehouse_db)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(SILVER_DDL)
        conn.executemany(
            """
            INSERT INTO silver_properties
            (property_id, property_name, market, asset_class, total_sqft, updated_at)
            VALUES (:property_id, :property_name, :market, :asset_class, :total_sqft, :updated_at)
            """,
            props,
        )
        conn.executemany(
            """
            INSERT INTO silver_leases
            (lease_id, property_id, tenant_name, monthly_rent_usd, leased_sqft,
             status, start_date, end_date, updated_at)
            VALUES (:lease_id, :property_id, :tenant_name, :monthly_rent_usd, :leased_sqft,
                    :status, :start_date, :end_date, :updated_at)
            """,
            leases,
        )
        conn.executemany(
            """
            INSERT INTO silver_work_orders
            (work_order_id, property_id, category, priority, created_at, completed_at,
             cost_usd, sla_hours, updated_at)
            VALUES (:work_order_id, :property_id, :category, :priority, :created_at, :completed_at,
                    :cost_usd, :sla_hours, :updated_at)
            """,
            work_orders,
        )
        conn.executescript(GOLD_SQL)
        conn.commit()

        counts = {
            "gold_property_occupancy": _export_table_to_csv(
                conn, "gold_property_occupancy", config.gold_dir
            ),
            "gold_market_revenue_summary": _export_table_to_csv(
                conn, "gold_market_revenue_summary", config.gold_dir
            ),
            "gold_facilities_sla": _export_table_to_csv(
                conn, "gold_facilities_sla", config.gold_dir
            ),
        }
    finally:
        conn.close()

    catalog.record_lineage(
        "silver", "silver_properties", "gold", "gold_property_occupancy",
        "Occupancy & market revenue rank join with silver_leases",
    )
    catalog.record_lineage(
        "silver", "silver_leases", "gold", "gold_property_occupancy",
        "Active lease aggregation CTE joined to properties",
    )
    catalog.record_lineage(
        "gold", "gold_property_occupancy", "gold", "gold_market_revenue_summary",
        "Market-level annualized rent and occupancy rollup",
    )
    catalog.record_lineage(
        "silver", "silver_work_orders", "gold", "gold_facilities_sla",
        "Resolution duration & SLA compliance rate calculation",
    )
    catalog.record_lineage(
        "silver", "silver_properties", "gold", "gold_facilities_sla",
        "Market enrichment join for work orders",
    )
    logger.info("Built Gold marts: %s", counts)
    return counts
