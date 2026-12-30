from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import dotenv
from dotenv import load_dotenv

load_dotenv()

def get_pii_salt() -> str:
    salt = os.getenv("PII_HASH_SALT")
    if not salt:
        print("WARNING: PII_HASH_SALT not set; using local dev fallback salt.")
        return "local-dev-only-change-in-prod"
    return salt


def hash_pii(value: object, salt: str) -> str | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    text = str(value).strip()
    if not text:
        return None
    return hashlib.sha256(f"{salt}:{text}".encode("utf-8")).hexdigest()


def atomic_write_parquet(df: pd.DataFrame, target_path: Path, staging_root: Path) -> int:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = staging_root / f"silver_stage_{uuid.uuid4().hex}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    try:
        staged_file = staging_dir / target_path.name
        df.to_parquet(staged_file, index=False)
        shutil.move(str(staged_file), str(target_path))
        return len(df)
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)


def read_bronze_table(bronze_dir: Path, table_name: str, lookback_dates: list[str] | None = None) -> pd.DataFrame:
    root = bronze_dir / table_name
    if not root.exists():
        return pd.DataFrame()

    files: list[Path] = []
    if lookback_dates:
        for d in lookback_dates:
            part = root / f"ingest_date={d}"
            if part.exists():
                files.extend(sorted(part.glob("*.parquet")))
    else:
        files = sorted(root.rglob("*.parquet"))

    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def log_audit(
    con: sqlite3.Connection,
    batch_id: str,
    run_date: str,
    source_name: str,
    rows_read: int,
    rows_quarantined: int,
    rows_written: int,
    status: str,
    error_message: str | None = None,
) -> None:
    con.execute(
        """
        INSERT OR REPLACE INTO pipeline_audit_log (
            batch_id, run_date, source_name, rows_read,
            rows_quarantined, rows_written, status, error_message
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (batch_id, run_date, source_name, rows_read, rows_quarantined, rows_written, status, error_message),
    )


def dedup_latest(df: pd.DataFrame, key_col: str, order_col: str) -> pd.DataFrame:
    if df.empty:
        return df
    work = df.copy()
    work["_order_ts"] = pd.to_datetime(work[order_col], utc=True, errors="coerce")
    # Bronze rows carry ingestion metadata as ingested_at; direct callers and
    # older batches may use the internal _ingested_at spelling.
    ingestion_col = "ingested_at" if "ingested_at" in work.columns else "_ingested_at"
    if ingestion_col not in work.columns:
        work[ingestion_col] = pd.NaT
    work = work.sort_values(["_order_ts", ingestion_col], ascending=[True, True], na_position="first")
    deduped = work.drop_duplicates(subset=[key_col], keep="last").drop(columns=["_order_ts"])
    return deduped.reset_index(drop=True)


def transform_customers_scd2(
    bronze_df: pd.DataFrame,
    silver_dir: Path,
    quarantine_dir: Path,
    staging_root: Path,
    run_date: str,
    salt: str,
) -> tuple[int, int, int]:
    rows_read = len(bronze_df)
    if bronze_df.empty:
        return 0, 0, 0

    df = bronze_df.copy()
    missing_key = df["customer_id"].isna() | (df["customer_id"].astype(str).str.strip() == "")
    bad_df = df[missing_key].copy()
    good_df = df[~missing_key].copy()

    quarantined_count = 0
    if not bad_df.empty:
        bad_df["_quarantine_reason"] = "missing_customer_id"
        quarantined_count = atomic_write_parquet(
            bad_df,
            quarantine_dir / "silver" / "dim_customer" / f"ingest_date={run_date}" / f"bad_{run_date}.parquet",
            staging_root,
        )

    dedup_df = dedup_latest(good_df, key_col="customer_id", order_col="updated_at")
    if dedup_df.empty:
        return rows_read, quarantined_count, 0

    dedup_df["customer_name_hash"] = dedup_df["customer_name"].map(lambda v: hash_pii(v, salt))
    dedup_df["contact_email_hash"] = dedup_df["contact_email"].map(lambda v: hash_pii(v, salt))
    dedup_df["delivery_address_hash"] = dedup_df["delivery_address"].map(lambda v: hash_pii(v, salt))

    tracked_cols = [
        "customer_name_hash",
        "contact_email_hash",
        "delivery_address_hash",
        "segment",
        "is_active",
    ]

    dim_path = silver_dir / "dim_customer" / "dim_customer.parquet"
    if dim_path.exists():
        existing = pd.read_parquet(dim_path)
    else:
        existing = pd.DataFrame(
            columns=[
                "customer_sk",
                "customer_id",
                "customer_name_hash",
                "contact_email_hash",
                "delivery_address_hash",
                "segment",
                "is_active",
                "valid_from",
                "valid_to",
                "is_current",
                "source_updated_at",
                "_ingested_at",
            ]
        )

    current_rows = existing[existing["is_current"] == True].copy() if not existing.empty else pd.DataFrame()
    current_by_id = current_rows.set_index("customer_id") if not current_rows.empty else pd.DataFrame()

    rows_to_close: set[str] = set()
    new_versions: list[dict[str, object]] = []

    for _, row in dedup_df.iterrows():
        cid = str(row["customer_id"])
        eff_from = pd.to_datetime(row["updated_at"], utc=True, errors="coerce")
        if pd.isna(eff_from):
            eff_from = datetime.now(timezone.utc)
        eff_iso = eff_from.isoformat()

        candidate = {
            "customer_name_hash": row["customer_name_hash"],
            "contact_email_hash": row["contact_email_hash"],
            "delivery_address_hash": row["delivery_address_hash"],
            "segment": row.get("segment"),
            "is_active": bool(row.get("is_active", True)),
        }

        if not current_by_id.empty and cid in current_by_id.index:
            prev = current_by_id.loc[cid]
            if isinstance(prev, pd.DataFrame):
                prev = prev.iloc[-1]
            changed = any(prev.get(col) != candidate[col] for col in tracked_cols)
            if not changed:
                continue
            rows_to_close.add(cid)

        new_versions.append(
            {
                "customer_sk": f"CSK_{uuid.uuid4().hex[:12]}",
                "customer_id": cid,
                **candidate,
                "valid_from": eff_iso,
                "valid_to": None,
                "is_current": True,
                "source_updated_at": eff_iso,
                "_ingested_at": row.get("ingested_at", row.get("_ingested_at")),
            }
        )

    if not existing.empty and rows_to_close:
        close_mask = (existing["is_current"] == True) & (existing["customer_id"].isin(rows_to_close))
        existing.loc[close_mask, "valid_to"] = datetime.now(timezone.utc).isoformat()
        existing.loc[close_mask, "is_current"] = False

    new_df = pd.DataFrame(new_versions)
    merged = pd.concat([existing, new_df], ignore_index=True) if not new_df.empty else existing
    written = atomic_write_parquet(merged, dim_path, staging_root)
    return rows_read, quarantined_count, written


def transform_shipments_silver(
    bronze_df: pd.DataFrame,
    silver_dir: Path,
    quarantine_dir: Path,
    staging_root: Path,
    run_date: str,
) -> tuple[int, int, int]:
    rows_read = len(bronze_df)
    if bronze_df.empty:
        return 0, 0, 0

    df = bronze_df.copy()
    df["shipment_weight_kg"] = pd.to_numeric(df["shipment_weight_kg"], errors="coerce")
    invalid_mask = (
        df["shipment_id"].isna()
        | df["customer_id"].isna()
        | df["carrier_id"].isna()
        | df["shipment_weight_kg"].isna()
        | (df["shipment_weight_kg"] < 0)
    )

    bad_df = df[invalid_mask].copy()
    good_df = df[~invalid_mask].copy()

    quarantined_count = 0
    if not bad_df.empty:
        bad_df["_quarantine_reason"] = "missing_keys_or_negative_weight"
        quarantined_count = atomic_write_parquet(
            bad_df,
            quarantine_dir / "silver" / "shipments_clean" / f"ingest_date={run_date}" / f"bad_{run_date}.parquet",
            staging_root,
        )

    dedup_df = dedup_latest(good_df, key_col="shipment_id", order_col="updated_at")
    out_path = silver_dir / "shipments_clean" / "shipments_clean.parquet"
    written = atomic_write_parquet(dedup_df, out_path, staging_root)
    return rows_read, quarantined_count, written


def transform_scans_and_sla(
    bronze_dir: Path,
    silver_dir: Path,
    quarantine_dir: Path,
    staging_root: Path,
    run_date: str,
) -> tuple[tuple[int, int, int], tuple[int, int, int]]:
    scans_df = read_bronze_table(bronze_dir, "carrier_scans")
    scans_read = len(scans_df)
    scans_q = 0
    scans_w = 0
    if not scans_df.empty:
        bad_mask = scans_df["scan_id"].isna() | scans_df["shipment_id"].isna() | scans_df["event_timestamp"].isna()
        bad_scans = scans_df[bad_mask].copy()
        good_scans = scans_df[~bad_mask].copy()
        if not bad_scans.empty:
            bad_scans["_quarantine_reason"] = "missing_scan_keys_or_timestamp"
            scans_q = atomic_write_parquet(
                bad_scans,
                quarantine_dir / "silver" / "carrier_scans_clean" / f"ingest_date={run_date}" / f"bad_{run_date}.parquet",
                staging_root,
            )
        dedup_scans = dedup_latest(good_scans, key_col="scan_id", order_col="event_timestamp")
        scans_w = atomic_write_parquet(
            dedup_scans,
            silver_dir / "carrier_scans_clean" / "carrier_scans_clean.parquet",
            staging_root,
        )

    sla_df = read_bronze_table(bronze_dir, "sla_tiers")
    sla_read = len(sla_df)
    sla_w = 0
    if not sla_df.empty:
        dedup_sla = dedup_latest(sla_df, key_col="carrier_id", order_col="snapshot_generated_at")
        sla_w = atomic_write_parquet(
            dedup_sla,
            silver_dir / "dim_carrier_sla" / "dim_carrier_sla.parquet",
            staging_root,
        )

    return (scans_read, scans_q, scans_w), (sla_read, 0, sla_w)


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform Bronze Parquet layers into Silver with SCD Type 2.")
    parser.add_argument("--run-date", type=str, required=True, help="YYYY-MM-DD")
    parser.add_argument("--control-db", type=Path, default=Path("data/audit/logistics_control.sqlite"))
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    args = parser.parse_args()

    staging_root = Path("data/audit/_staging")
    salt = get_pii_salt()

    with sqlite3.connect(args.control_db) as con:
        cust_bronze = read_bronze_table(args.bronze_dir, "customers")
        c_read, c_q, c_w = transform_customers_scd2(
            cust_bronze, args.silver_dir, args.quarantine_dir, staging_root, args.run_date, salt
        )
        log_audit(con, f"silver_{args.run_date}_dim_customer", args.run_date, "silver_dim_customer", c_read, c_q, c_w, "SUCCESS")

        shp_bronze = read_bronze_table(args.bronze_dir, "shipments")
        s_read, s_q, s_w = transform_shipments_silver(
            shp_bronze, args.silver_dir, args.quarantine_dir, staging_root, args.run_date
        )
        log_audit(con, f"silver_{args.run_date}_shipments", args.run_date, "silver_shipments_clean", s_read, s_q, s_w, "SUCCESS")

        (sc_r, sc_q, sc_w), (sla_r, sla_q, sla_w) = transform_scans_and_sla(
            args.bronze_dir, args.silver_dir, args.quarantine_dir, staging_root, args.run_date
        )
        log_audit(con, f"silver_{args.run_date}_scans", args.run_date, "silver_carrier_scans_clean", sc_r, sc_q, sc_w, "SUCCESS")
        log_audit(con, f"silver_{args.run_date}_sla", args.run_date, "silver_dim_carrier_sla", sla_r, sla_q, sla_w, "SUCCESS")
        con.commit()

    print(
        f"Silver complete for {args.run_date} | "
        f"dim_customer={c_w} (q={c_q}), shipments={s_w} (q={s_q}), scans={sc_w} (q={sc_q}), sla={sla_w}"
    )


if __name__ == "__main__":
    main()
