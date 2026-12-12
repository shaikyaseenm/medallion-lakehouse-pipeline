"""SQLite metadata catalog tracking incremental checkpoints, runs, and lineage."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS processed_files (
    source_name TEXT NOT NULL,
    file_name TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    batch_id TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    PRIMARY KEY (source_name, file_name, file_sha256)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    batch_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    bronze_rows INTEGER DEFAULT 0,
    silver_rows INTEGER DEFAULT 0,
    quarantined_rows INTEGER DEFAULT 0,
    gold_rows INTEGER DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS table_lineage (
    source_layer TEXT NOT NULL,
    source_entity TEXT NOT NULL,
    target_layer TEXT NOT NULL,
    target_entity TEXT NOT NULL,
    transformation TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (source_layer, source_entity, target_layer, target_entity)
);
"""


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted in ISO-8601."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class MetadataCatalog:
    """Manages incremental file watermarks, batch run history, and lineage."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def is_file_processed(self, source_name: str, file_name: str, file_sha256: str) -> bool:
        """Check whether an exact source file version was already ingested."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM processed_files
                WHERE source_name = ? AND file_name = ? AND file_sha256 = ?
                """,
                (source_name, file_name, file_sha256),
            ).fetchone()
            return row is not None

    def record_processed_file(
        self,
        source_name: str,
        file_name: str,
        file_sha256: str,
        row_count: int,
        batch_id: str,
    ) -> None:
        """Persist checkpoint for an ingested landing file."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO processed_files
                (source_name, file_name, file_sha256, row_count, batch_id, processed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (source_name, file_name, file_sha256, row_count, batch_id, utc_now_iso()),
            )

    def start_run(self, batch_id: str, mode: str) -> None:
        """Record start of a pipeline run."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_runs (batch_id, mode, status, started_at)
                VALUES (?, ?, 'RUNNING', ?)
                """,
                (batch_id, mode, utc_now_iso()),
            )

    def finish_run(
        self,
        batch_id: str,
        status: str,
        bronze_rows: int = 0,
        silver_rows: int = 0,
        quarantined_rows: int = 0,
        gold_rows: int = 0,
        error_message: str | None = None,
    ) -> None:
        """Update run record upon completion or failure."""
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE pipeline_runs
                SET status = ?, finished_at = ?, bronze_rows = ?, silver_rows = ?,
                    quarantined_rows = ?, gold_rows = ?, error_message = ?
                WHERE batch_id = ?
                """,
                (
                    status,
                    utc_now_iso(),
                    bronze_rows,
                    silver_rows,
                    quarantined_rows,
                    gold_rows,
                    error_message,
                    batch_id,
                ),
            )

    def record_lineage(
        self,
        source_layer: str,
        source_entity: str,
        target_layer: str,
        target_entity: str,
        transformation: str,
    ) -> None:
        """Upsert a directed dataset lineage edge."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO table_lineage
                (source_layer, source_entity, target_layer, target_entity,
                 transformation, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    source_layer,
                    source_entity,
                    target_layer,
                    target_entity,
                    transformation,
                    utc_now_iso(),
                ),
            )

    def list_runs(self) -> List[Dict[str, Any]]:
        """Return all pipeline runs ordered newest first."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM pipeline_runs ORDER BY started_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def list_lineage(self) -> List[Dict[str, Any]]:
        """Return all recorded lineage edges."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT source_layer, source_entity, target_layer, target_entity, transformation
                FROM table_lineage
                ORDER BY source_layer, source_entity, target_layer, target_entity
                """
            ).fetchall()
            return [dict(r) for r in rows]
