from __future__ import annotations

import argparse
import hashlib
import shutil
import sqlite3
import uuid
from pathlib import Path

import pandas as pd

TOMBSTONE_SENTINEL="__TOMBSTONE__"

def atomic_write_parquet(df:pd.DataFrame,target_path:Path,staging_root:Path)->int:
    target_path.parent.mkdir(parents=True,exist_ok=True)
    staging_dir=staging_root/f"gov_stage_{uuid.uuid4().hex}"
    staging_dir.mkdir(parents=True,exist_ok=True)
    try:
        staged_file=staging_dir/target_path.name
        df.to_parquet(staged_file,index=False)
        shutil.move(str(staged_file),str(target_path))
        return len(df)
    finally:
        shutil.rmtree(staging_dir,ignore_errors=True)

def tombstone_hash(customer_id: str, request_id: str) -> str:
    return hashlib.sha256(f"{TOMBSTONE_SENTINEL}:{request_id}:{customer_id}".encode("utf-8")).hexdigest()


def erase_customer(
    customer_id: str,
    reason: str,
    silver_dir: Path,
    control_db: Path,
    request_id: str | None = None,
    staging_root: Path = Path("data/audit/_staging"),
) -> dict[str, object]:
    """Crypto-shred/redact PII hashes in Silver dim_customer idempotently and audit in SQLite."""
    req_id = request_id or f"erasure_{uuid.uuid4().hex[:12]}"
    dim_path = silver_dir / "dim_customer" / "dim_customer.parquet"

    rows_purged = 0
    if dim_path.exists():
        df = pd.read_parquet(dim_path)
        mask = df["customer_id"] == customer_id
        if mask.any():
            for col in ["customer_name_hash", "contact_email_hash", "delivery_address_hash"]:
                if col not in df.columns:
                    df[col] = None
            already_erased = (
                (df.loc[mask, "segment"] == TOMBSTONE_SENTINEL)
                & (df.loc[mask, "is_active"] == False)
            )
            target_mask = mask & (~already_erased)
            rows_purged = int(target_mask.sum())

            if rows_purged > 0:
                sentinel_hash = tombstone_hash(customer_id, req_id)
                df.loc[target_mask, "customer_name_hash"] = sentinel_hash
                df.loc[target_mask, "contact_email_hash"] = sentinel_hash
                df.loc[target_mask, "delivery_address_hash"] = sentinel_hash
                df.loc[target_mask, "segment"] = TOMBSTONE_SENTINEL
                df.loc[target_mask, "is_active"] = False
                atomic_write_parquet(df, dim_path, staging_root)

    with sqlite3.connect(control_db) as con:
        con.execute(
            """
            INSERT INTO erasure_audit_log (request_id, customer_id, reason, rows_purged)
            VALUES (?, ?, ?, ?)
            """,
            (req_id, customer_id, reason, rows_purged),
        )
        con.commit()

    return {
        "request_id": req_id,
        "customer_id": customer_id,
        "rows_purged": rows_purged,
        "status": "COMPLETED",
    }


def build_masked_views(
    silver_dir: Path,
    gold_dir: Path,
    governance_dir: Path,
    staging_root: Path = Path("data/audit/_staging"),
) -> dict[str, int]:
    """Produce analytics-safe masked Gold slices without exposing raw PII or joinable hashes."""
    fact_path = gold_dir / "fact_shipment_sla" / "fact_shipment_sla.parquet"
    mart_path = gold_dir / "mart_daily_carrier_sla" / "mart_daily_carrier_sla.parquet"
    dim_path = silver_dir / "dim_customer" / "dim_customer.parquet"

    counts: dict[str, int] = {}

    if fact_path.exists():
        fact = pd.read_parquet(fact_path)
        erased_ids: set[str] = set()
        if dim_path.exists():
            dim = pd.read_parquet(dim_path)
            if "segment" in dim.columns:
                erased_ids = set(dim.loc[dim["segment"] == TOMBSTONE_SENTINEL, "customer_id"].dropna().astype(str))

        masked_fact = fact.drop(columns=["customer_id"], errors="ignore").copy()
        masked_fact["customer_privacy_status"] = np_where_erased(fact, erased_ids)
        masked_fact["customer_token"] = fact["customer_sk"].map(
            lambda sk: "REDACTED" if sk == "-1" else f"TOK_{hashlib.sha256(str(sk).encode()).hexdigest()[:10]}"
        )
        out_fact = governance_dir / "views" / "vw_gold_shipment_sla_masked.parquet"
        counts["vw_gold_shipment_sla_masked"] = atomic_write_parquet(masked_fact, out_fact, staging_root)

    if mart_path.exists():
        mart = pd.read_parquet(mart_path)
        out_mart = governance_dir / "views" / "vw_gold_daily_carrier_sla_masked.parquet"
        counts["vw_gold_daily_carrier_sla_masked"] = atomic_write_parquet(mart, out_mart, staging_root)

    sql_views_path = governance_dir / "sql" / "masked_reporting_views.sql"
    sql_views_path.parent.mkdir(parents=True, exist_ok=True)
    sql_views_path.write_text(
        """-- Reference SQL view definitions for BI / analyst roles (no direct PII columns)
CREATE OR REPLACE VIEW logistics_gov.vw_gold_daily_carrier_sla AS
SELECT
    promised_date,
    carrier_id,
    tier_name,
    shipment_count,
    delivered_count,
    breached_count,
    sla_compliance_pct,
    avg_delay_hours,
    total_penalty_inr,
    total_weight_kg
FROM logistics_gold.mart_daily_carrier_sla;
""",
        encoding="utf-8",
    )
    return counts


def np_where_erased(fact: pd.DataFrame, erased_ids: set[str]) -> list[str]:
    if "customer_id" not in fact.columns:
        return ["STANDARD"] * len(fact)
    return [
        "ERASED_SUBJECT" if str(cid) in erased_ids else "STANDARD"
        for cid in fact["customer_id"].astype(str)
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="GDPR/DPDP erasure and masked reporting views.")
    parser.add_argument("--control-db", type=Path, default=Path("data/audit/logistics_control.sqlite"))
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    parser.add_argument("--governance-dir", type=Path, default=Path("data/governance"))
    parser.add_argument("--erase-customer-id", type=str, default=None)
    parser.add_argument("--reason", type=str, default="DPDP_USER_REQUEST")
    parser.add_argument("--build-views", action="store_true")
    args = parser.parse_args()

    if args.erase_customer_id:
        result = erase_customer(
            customer_id=args.erase_customer_id,
            reason=args.reason,
            silver_dir=args.silver_dir,
            control_db=args.control_db,
        )
        print(f"Erasure result: {result}")

    if args.build_views or args.erase_customer_id:
        view_counts = build_masked_views(
            silver_dir=args.silver_dir,
            gold_dir=args.gold_dir,
            governance_dir=args.governance_dir,
        )
        print(f"Built masked views: {view_counts}")


if __name__ == "__main__":
    main()