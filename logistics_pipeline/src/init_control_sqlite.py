from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path


def init_control_sqlite(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for folder in ["sources", "bronze", "silver", "gold", "quarantine", "audit"]:
        Path("data", folder).mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(db_path) as con:
        con.executescript(
            """
            CREATE TABLE IF NOT EXISTS pipeline_control (
                source_name TEXT PRIMARY KEY,
                load_type TEXT NOT NULL,
                last_watermark TEXT,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS pipeline_audit_log (
                batch_id TEXT PRIMARY KEY,
                run_date TEXT NOT NULL,
                source_name TEXT NOT NULL,
                rows_read INTEGER NOT NULL,
                rows_quarantined INTEGER NOT NULL,
                rows_written INTEGER NOT NULL,
                status TEXT NOT NULL,
                error_message TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS erasure_audit_log (
                request_id TEXT PRIMARY KEY,
                customer_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                rows_purged INTEGER NOT NULL,
                executed_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            INSERT OR IGNORE INTO pipeline_control (source_name, load_type, last_watermark)
            VALUES
                ('pg_customers', 'INCREMENTAL', '1970-01-01T00:00:00+00:00'),
                ('pg_shipments', 'INCREMENTAL', '1970-01-01T00:00:00+00:00'),
                ('carrier_scans', 'INCREMENTAL_FILE', '1970-01-01T00:00:00+00:00'),
                ('sla_tiers', 'FULL', NULL);
            """
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialize local SQLite control database.")
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/audit/logistics_control.sqlite"),
    )
    args = parser.parse_args()

    init_control_sqlite(args.db_path)
    print(f"Initialized SQLite control DB at {args.db_path}")


if __name__ == "__main__":
    main()