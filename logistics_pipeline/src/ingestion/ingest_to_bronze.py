from ..db_connect import get_conninfo

import argparse

import csv
import json

import os
import shutil

import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg

REQUIRED_SCANS_COLUMNS=["scan_id","shipment_id","event_timestamp","status","hub_code"]

def get_watermark(sqlite_con:sqlite3.Connection,source_name:str)->str:
    cur=sqlite_con.execute(
        "SELECT last_watermark FROM pipeline_control WHERE source_name=?",
        (source_name,),
    )
    row=cur.fetchone()
    return row[0] if row and row[0] else "1970-01-01T00:00:00+00:00"

def update_watermark(sqlite_con:sqlite3.Connection,source_name:str,new_watermark:str)->None:
    sqlite_con.execute(
        """
        UPDATE pipeline_control
        SET last_watermark=?,updated_At=CURRENT_TIMESTAMP
        WHERE source_name=?
        """,
        (new_watermark,source_name),
    )

def log_audit(
        sqlite_con: sqlite3.Connection,
        batch_id: str,
        run_date: str,
        source_name: str,
        rows_read: int,
        rows_quarantined: int,
        rows_written: int,
        status: int,
        error_message: str | None=None,
) -> None:
    sqlite_con.execute(
        """
        INSERT OR REPLACE INTO pipeline_audit_log (
            batch_id, run_date, source_name, rows_read,
            rows_quarantined, rows_written, status, error_message
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            batch_id,
            run_date,
            source_name,
            rows_read,
            rows_quarantined,
            rows_written,
            status,
            error_message,
        ),
    )

def atomic_write_parquet(
        df: pd.DataFrame,
        target_dir: Path,
        filename: str,
        staging_root: Path
)->int:
    target_dir.mkdir(parents=True, exist_ok=True)
    staging_dir=staging_root/f"stage_{uuid.uuid4().hex}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    try:
        staged_file=staging_dir/filename
        df.to_parquet(staged_file,index=False)
        final_file=target_dir/filename
        shutil.move(str(staged_file),str(final_file))
        return len(df)
    finally:
        shutil.rmtree(staging_dir,ignore_errors=True)

def attach_bronze_metadata(
        df:pd.DataFrame,
        batch_id:str,
        source_name:str,
        source_file:str,
        ingested_At:str,
)-> pd.DataFrame:
    out=df.copy()
    out["batch_id"]=batch_id
    out["source_name"]=source_name  
    out["source_file"]=source_file
    out["ingested_at"]=ingested_At
    return out

def ingest_postgres_table(
        pg_conn:psycopg.Connection,
        sqlite_con: sqlite3.Connection,
        table_name: str,
        run_date:str,
        bronze_root: Path,
        staging_root: Path,
        overlap_minutes:int =15,
)->None:
    source_name=f"pg_{table_name}"
    batch_id=f"batch_{run_date}_{source_name}_{uuid.uuid4().hex[:8]}"
    ingested_at=datetime.now(timezone.utc).isoformat()

    raw_wm=get_watermark(sqlite_con,source_name)
    wm_dt=datetime.fromisoformat(raw_wm.replace("Z", "+00:00"))
    if wm_dt.tzinfo is None:
        wm_dt=wm_dt.replace(tzinfo=timezone.utc)
    query_from=wm_dt-timedelta(minutes=overlap_minutes)

    try:
        with pg_conn.cursor() as cur:
            cur.execute(
                f"SELECT * FROM logistics_src.{table_name} WHERE updated_at >= %s ORDER BY updated_at",
                (query_from,),
            )
            columns=[desc.name for desc in cur.description]
            rows=cur.fetchall()

        df = pd.DataFrame(rows, columns=columns)
        rows_read=len(df)

        if rows_read>0:
            stamped=attach_bronze_metadata(
                df=df,
                batch_id=batch_id,
                source_name=source_name,
                source_file=f"postgres:logistics_src.{table_name}",
                ingested_At=ingested_at,
            )
            out_dir=bronze_root/table_name/f"ingest_date={run_date}"
            rows_written=atomic_write_parquet(
                stamped,out_dir,f"{table_name}_{batch_id}.parquet",staging_root
            )

            max_updated=pd.to_datetime(df["updated_at"],utc=True).max()
            if pd.notna(max_updated):
                update_watermark(sqlite_con,source_name,max_updated.isoformat())
        else:
            rows_written=0

        log_audit(sqlite_con,batch_id,run_date,source_name,rows_read,0,rows_written,"SUCCESS")
        sqlite_con.commit()
        print(f"[{source_name}] read={rows_read} written={rows_written} status=SUCCESS")
    except Exception as exc:
        sqlite_con.rollback()
        log_audit(sqlite_con,batch_id,run_date,source_name,0,0,0,"FAILED",str(exc))
        sqlite_con.commit()
        raise

def ingest_carrier_scans_csv(
    sqlite_con: sqlite3.Connection,
    run_date: str,
    sources_dir: Path,
    bronze_root: Path,
    quarantine_root: Path,
    staging_root: Path,
) -> None:
    source_name = "carrier_scans"
    filename = f"carrier_scans_{run_date}.csv"
    csv_path = sources_dir / filename
    batch_id = f"batch_{run_date}_{source_name}_{uuid.uuid4().hex[:8]}"
    ingested_at = datetime.now(timezone.utc).isoformat()

    if not csv_path.exists():
        log_audit(sqlite_con, batch_id, run_date, source_name, 0, 0, 0, "SKIPPED", "File not found")
        sqlite_con.commit()
        print(f"[{source_name}] missing file {csv_path}, status=SKIPPED")
        return

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames or []
        records = list(reader)

    rows_read = len(records)
    missing_cols = [c for c in REQUIRED_SCANS_COLUMNS if c not in headers]
    df = pd.DataFrame(records)

    if missing_cols:
        # Schema drift: quarantine entire file with reason instead of polluting Bronze
        q_df = attach_bronze_metadata(df, batch_id, source_name, filename, ingested_at)
        q_df["_quarantine_reason"] = f"missing_columns:{','.join(missing_cols)}"
        q_dir = quarantine_root / source_name / f"ingest_date={run_date}"
        q_count = atomic_write_parquet(q_df, q_dir, f"drift_{batch_id}.parquet", staging_root)
        log_audit(
            sqlite_con,
            batch_id,
            run_date,
            source_name,
            rows_read,
            q_count,
            0,
            "QUARANTINED",
            f"Missing columns: {missing_cols}",
        )
        sqlite_con.commit()
        print(f"[{source_name}] read={rows_read} quarantined={q_count} status=QUARANTINED")
        return

    stamped = attach_bronze_metadata(df, batch_id, source_name, filename, ingested_at)
    out_dir = bronze_root / source_name / f"ingest_date={run_date}"
    rows_written = atomic_write_parquet(stamped, out_dir, f"{source_name}_{batch_id}.parquet", staging_root)
    update_watermark(sqlite_con, source_name, ingested_at)
    log_audit(sqlite_con, batch_id, run_date, source_name, rows_read, 0, rows_written, "SUCCESS")
    sqlite_con.commit()
    print(f"[{source_name}] read={rows_read} written={rows_written} status=SUCCESS")


def ingest_sla_tiers_json(
    sqlite_con: sqlite3.Connection,
    run_date: str,
    sources_dir: Path,
    bronze_root: Path,
    staging_root: Path,
) -> None:
    source_name = "sla_tiers"
    json_path = sources_dir / "sla_tiers.json"
    batch_id = f"batch_{run_date}_{source_name}_{uuid.uuid4().hex[:8]}"
    ingested_at = datetime.now(timezone.utc).isoformat()

    if not json_path.exists():
        log_audit(sqlite_con, batch_id, run_date, source_name, 0, 0, 0, "SKIPPED", "File not found")
        sqlite_con.commit()
        print(f"[{source_name}] missing file {json_path}, status=SKIPPED")
        return

    payload: dict[str, Any] = json.loads(json_path.read_text(encoding="utf-8"))
    tiers = payload.get("tiers", [])
    df = pd.DataFrame(tiers)
    if not df.empty:
        df["snapshot_generated_at"] = payload.get("snapshot_generated_at")
    rows_read = len(df)

    stamped = attach_bronze_metadata(df, batch_id, source_name, json_path.name, ingested_at)
    out_dir = bronze_root / source_name / f"ingest_date={run_date}"
    rows_written = atomic_write_parquet(stamped, out_dir, f"{source_name}_{batch_id}.parquet", staging_root)
    update_watermark(sqlite_con, source_name, ingested_at)
    log_audit(sqlite_con, batch_id, run_date, source_name, rows_read, 0, rows_written, "SUCCESS")
    sqlite_con.commit()
    print(f"[{source_name}] read={rows_read} written={rows_written} status=SUCCESS")


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Postgres, CSV, and JSON sources into Bronze.")
    parser.add_argument("--run-date", type=str, required=True, help="YYYY-MM-DD")
    parser.add_argument("--control-db", type=Path, default=Path("data/audit/logistics_control.sqlite"))
    parser.add_argument("--sources-dir", type=Path, default=Path("data/sources"))
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--overlap-minutes", type=int, default=15)
    args = parser.parse_args()

    staging_root = Path("data/audit/_staging")
    sqlite_con = sqlite3.connect(args.control_db)

    try:
        # Ensure watermark entries exist even if run standalone
        for src, load_type, wm in [
            ("pg_customers", "INCREMENTAL", "1970-01-01T00:00:00+00:00"),
            ("pg_shipments", "INCREMENTAL", "1970-01-01T00:00:00+00:00"),
            ("carrier_scans", "INCREMENTAL_FILE", "1970-01-01T00:00:00+00:00"),
            ("sla_tiers", "FULL", None),
        ]:
            sqlite_con.execute(
                "INSERT OR IGNORE INTO pipeline_control (source_name, load_type, last_watermark) VALUES (?, ?, ?)",
                (src, load_type, wm),
            )
        sqlite_con.commit()

        with psycopg.connect(get_conninfo()) as pg_conn:
            ingest_postgres_table(
                pg_conn, sqlite_con, "customers", args.run_date,
                args.bronze_dir, staging_root, args.overlap_minutes,
            )
            ingest_postgres_table(
                pg_conn, sqlite_con, "shipments", args.run_date,
                args.bronze_dir, staging_root, args.overlap_minutes,
            )

        ingest_carrier_scans_csv(
            sqlite_con, args.run_date, args.sources_dir,
            args.bronze_dir, args.quarantine_dir, staging_root,
        )
        ingest_sla_tiers_json(
            sqlite_con, args.run_date, args.sources_dir,
            args.bronze_dir, staging_root,
        )
    finally:
        sqlite_con.close()


if __name__ == "__main__":
    main()
