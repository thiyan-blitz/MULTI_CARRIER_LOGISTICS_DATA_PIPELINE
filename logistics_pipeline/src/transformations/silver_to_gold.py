from __future__ import annotations

import argparse
import shutil
import sqlite3
import uuid
from pathlib import Path

import numpy as np
import pandas as pd


def atomic_write_parquet(df: pd.DataFrame, target_path: Path, staging_root: Path) -> int:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = staging_root / f"gold_stage_{uuid.uuid4().hex}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    try:
        staged_file = staging_dir / target_path.name
        df.to_parquet(staged_file, index=False)
        shutil.move(str(staged_file), str(target_path))
        return len(df)
    finally:
        shutil.rmtree(staging_dir, ignore_errors=True)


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


def build_dim_date(shipments: pd.DataFrame) -> pd.DataFrame:
    ts_series: list[pd.Series] = []
    for col in ["created_at", "promised_delivery_at", "actual_delivery_at"]:
        if col in shipments.columns:
            parsed = pd.to_datetime(shipments[col], utc=True, errors="coerce").dropna()
            if not parsed.empty:
                ts_series.append(parsed.dt.tz_convert(None).dt.normalize())

    if not ts_series:
        return pd.DataFrame(columns=["date_key", "date", "year", "month", "day", "day_of_week", "is_weekend"])

    min_dt = min(s.min() for s in ts_series)
    max_dt = max(s.max() for s in ts_series)
    dates = pd.date_range(min_dt, max_dt, freq="D")

    return pd.DataFrame(
        {
            "date_key": dates.strftime("%Y%m%d").astype(int),
            "date": dates.strftime("%Y-%m-%d"),
            "year": dates.year,
            "month": dates.month,
            "day": dates.day,
            "day_of_week": dates.day_name(),
            "is_weekend": dates.day_of_week >= 5,
        }
    )


def build_fact_and_mart(
    shipments: pd.DataFrame,
    customers: pd.DataFrame,
    sla: pd.DataFrame,
    scans: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    shp = shipments.copy()
    shp["is_deleted"] = shp.get("is_deleted", False).fillna(False).astype(bool)
    shp = shp[~shp["is_deleted"]].copy()

    # Current customer SK lookup + -1 unknown fallback
    if not customers.empty and "is_current" in customers.columns:
        curr_cust = customers[customers["is_current"] == True][["customer_id", "customer_sk"]].drop_duplicates(
            subset=["customer_id"], keep="last"
        )
    else:
        curr_cust = pd.DataFrame(columns=["customer_id", "customer_sk"])

    fact = shp.merge(curr_cust, on="customer_id", how="left")
    fact["customer_sk"] = fact["customer_sk"].fillna("-1")

    # SLA rules join
    if not sla.empty:
        sla_cols = [
            c
            for c in ["carrier_id", "tier_name", "sla_hours", "penalty_per_hour_inr", "grace_minutes"]
            if c in sla.columns
        ]
        fact = fact.merge(sla[sla_cols].drop_duplicates(subset=["carrier_id"]), on="carrier_id", how="left")
    else:
        fact["tier_name"] = "UNKNOWN"
        fact["sla_hours"] = np.nan
        fact["penalty_per_hour_inr"] = 0.0
        fact["grace_minutes"] = 0.0

    fact["sla_hours"] = pd.to_numeric(fact["sla_hours"], errors="coerce").fillna(72.0)
    fact["penalty_per_hour_inr"] = pd.to_numeric(fact["penalty_per_hour_inr"], errors="coerce").fillna(0.0)
    fact["grace_minutes"] = pd.to_numeric(fact["grace_minutes"], errors="coerce").fillna(0.0)

    # Latest scan count & last hub per shipment (optional enrichment)
    if not scans.empty and "shipment_id" in scans.columns:
        scan_agg = (
            scans.groupby("shipment_id", as_index=False)
            .agg(scan_count=("scan_id", "count"), last_hub=("hub_code", "last"))
        )
        fact = fact.merge(scan_agg, on="shipment_id", how="left")
    else:
        fact["scan_count"] = 0
        fact["last_hub"] = None
    fact["scan_count"] = fact["scan_count"].fillna(0).astype(int)

    # Business timestamps for SLA math (never _ingested_at)
    promised_dt = pd.to_datetime(fact["promised_delivery_at"], utc=True, errors="coerce")
    actual_dt = pd.to_datetime(fact["actual_delivery_at"], utc=True, errors="coerce")
    created_dt = pd.to_datetime(fact["created_at"], utc=True, errors="coerce")

    grace_delta = pd.to_timedelta(fact["grace_minutes"], unit="m")
    diff_hours = (actual_dt - (promised_dt + grace_delta)).dt.total_seconds() / 3600.0

    fact["delay_hours"] = np.where(actual_dt.notna() & promised_dt.notna(), np.round(diff_hours, 2), np.nan)
    fact["sla_breached"] = np.where(
        actual_dt.notna() & promised_dt.notna(),
        fact["delay_hours"] > 0,
        False,
    )
    billable_delay_hours = np.where(
        fact["sla_breached"],
        np.ceil(np.maximum(fact["delay_hours"], 0.0)),
        0.0,
    )
    fact["penalty_inr"] = np.round(billable_delay_hours * fact["penalty_per_hour_inr"], 2)

    fact["created_date_key"] = created_dt.dt.tz_convert(None).dt.strftime("%Y%m%d")
    fact["promised_date"] = promised_dt.dt.tz_convert(None).dt.strftime("%Y-%m-%d")
    fact["promised_date_key"] = promised_dt.dt.tz_convert(None).dt.strftime("%Y%m%d")
    fact["shipment_weight_kg"] = pd.to_numeric(fact["shipment_weight_kg"], errors="coerce").fillna(0.0)

    fact_cols = [
        "shipment_id",
        "customer_sk",
        "customer_id",
        "carrier_id",
        "tier_name",
        "origin_hub",
        "dest_hub",
        "last_hub",
        "status",
        "created_date_key",
        "promised_date",
        "promised_date_key",
        "shipment_weight_kg",
        "scan_count",
        "sla_hours",
        "grace_minutes",
        "delay_hours",
        "sla_breached",
        "penalty_inr",
    ]
    fact_out = fact[fact_cols].drop_duplicates(subset=["shipment_id"], keep="last").reset_index(drop=True)

    # Mart: daily carrier SLA summary
    mart = (
        fact_out.groupby(["promised_date", "carrier_id", "tier_name"], dropna=False, as_index=False)
        .agg(
            shipment_count=("shipment_id", "count"),
            delivered_count=("status", lambda s: int((s == "DELIVERED").sum())),
            breached_count=("sla_breached", "sum"),
            avg_delay_hours=("delay_hours", "mean"),
            total_penalty_inr=("penalty_inr", "sum"),
            total_weight_kg=("shipment_weight_kg", "sum"),
        )
    )
    mart["breached_count"] = mart["breached_count"].astype(int)
    mart["sla_compliance_pct"] = np.where(
        mart["shipment_count"] > 0,
        np.round((1.0 - mart["breached_count"] / mart["shipment_count"]) * 100.0, 2),
        100.0,
    )
    mart["avg_delay_hours"] = np.round(mart["avg_delay_hours"], 2)
    mart["total_penalty_inr"] = np.round(mart["total_penalty_inr"], 2)
    mart["total_weight_kg"] = np.round(mart["total_weight_kg"], 2)

    return fact_out, mart


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold star schema and SLA marts from Silver.")
    parser.add_argument("--run-date", type=str, required=True, help="YYYY-MM-DD")
    parser.add_argument("--control-db", type=Path, default=Path("data/audit/logistics_control.sqlite"))
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    args = parser.parse_args()

    staging_root = Path("data/audit/_staging")

    shipments = pd.read_parquet(args.silver_dir / "shipments_clean" / "shipments_clean.parquet")
    customers_path = args.silver_dir / "dim_customer" / "dim_customer.parquet"
    scans_path = args.silver_dir / "carrier_scans_clean" / "carrier_scans_clean.parquet"
    sla_path = args.silver_dir / "dim_carrier_sla" / "dim_carrier_sla.parquet"

    customers = pd.read_parquet(customers_path) if customers_path.exists() else pd.DataFrame()
    scans = pd.read_parquet(scans_path) if scans_path.exists() else pd.DataFrame()
    sla = pd.read_parquet(sla_path) if sla_path.exists() else pd.DataFrame()

    dim_date = build_dim_date(shipments)
    fact_sla, mart_daily = build_fact_and_mart(shipments, customers, sla, scans)

    d_rows = atomic_write_parquet(dim_date, args.gold_dir / "dim_date" / "dim_date.parquet", staging_root)
    f_rows = atomic_write_parquet(fact_sla, args.gold_dir / "fact_shipment_sla" / "fact_shipment_sla.parquet", staging_root)
    m_rows = atomic_write_parquet(
        mart_daily, args.gold_dir / "mart_daily_carrier_sla" / "mart_daily_carrier_sla.parquet", staging_root
    )

    with sqlite3.connect(args.control_db) as con:
        log_audit(con, f"gold_{args.run_date}_dim_date", args.run_date, "gold_dim_date", len(shipments), 0, d_rows, "SUCCESS")
        log_audit(con, f"gold_{args.run_date}_fact_sla", args.run_date, "gold_fact_shipment_sla", len(shipments), 0, f_rows, "SUCCESS")
        log_audit(con, f"gold_{args.run_date}_mart_sla", args.run_date, "gold_mart_daily_carrier_sla", len(fact_sla), 0, m_rows, "SUCCESS")
        con.commit()

    print(f"Gold complete for {args.run_date} | dim_date={d_rows}, fact_shipment_sla={f_rows}, mart_daily_carrier_sla={m_rows}")


if __name__ == "__main__":
    main()