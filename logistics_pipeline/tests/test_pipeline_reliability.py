from __future__ import annotations

import csv
import json
import sqlite3
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from src.governance.erasure_and_views import TOMBSTONE_SENTINEL, build_masked_views, erase_customer
from src.ingestion.ingest_to_bronze import ingest_carrier_scans_csv, ingest_sla_tiers_json
from src.init_control_sqlite import init_control_sqlite
from src.transformations.bronze_to_silver import transform_customers_scd2, transform_shipments_silver
from src.transformations.silver_to_gold import build_dim_date, build_fact_and_mart


def _setup_workspace(tmp_path: Path) -> tuple[Path, Path, Path, Path, Path]:
    control_db = tmp_path / "audit" / "logistics_control.sqlite"
    init_control_sqlite(control_db)
    sources_dir = tmp_path / "sources"
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    quarantine_dir = tmp_path / "quarantine"
    sources_dir.mkdir(parents=True, exist_ok=True)
    return control_db, sources_dir, bronze_dir, silver_dir, gold_dir


def test_schema_drift_quarantines_csv_and_logs_audit(tmp_path: Path) -> None:
    control_db, sources_dir, bronze_dir, _, _ = _setup_workspace(tmp_path)
    quarantine_dir = tmp_path / "quarantine"
    staging_root = tmp_path / "audit" / "_staging"
    run_date = "2026-12-29"

    csv_path = sources_dir / f"carrier_scans_{run_date}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["shipment_id", "event_timestamp", "status", "facility_code"])
        writer.writeheader()
        writer.writerow(
            {
                "shipment_id": "SHP_0000001",
                "event_timestamp": "2026-12-29T01:00:00+00:00",
                "status": "IN_TRANSIT",
                "facility_code": "MAA_H1",
            }
        )

    with sqlite3.connect(control_db) as con:
        ingest_carrier_scans_csv(con, run_date, sources_dir, bronze_dir, quarantine_dir, staging_root)
        row = con.execute(
            "SELECT status, rows_quarantined, rows_written FROM pipeline_audit_log WHERE run_date = ?",
            (run_date,),
        ).fetchone()

    assert row == ("QUARANTINED", 1, 0)
    assert not (bronze_dir / "carrier_scans" / f"ingest_date={run_date}").exists()
    assert list((quarantine_dir / "carrier_scans" / f"ingest_date={run_date}").glob("*.parquet"))


def test_scd2_closes_old_customer_version_and_erasure_is_idempotent(tmp_path: Path) -> None:
    control_db, _, _, silver_dir, _ = _setup_workspace(tmp_path)
    quarantine_dir = tmp_path / "quarantine"
    staging_root = tmp_path / "audit" / "_staging"

    batch_1 = pd.DataFrame(
        [
            {
                "customer_id": "CUST_00001",
                "customer_name": "Apex Supply Co 001",
                "contact_email": "ops1@example.com",
                "delivery_address": "Chennai Old Rd",
                "segment": "B2B_MID",
                "is_active": True,
                "updated_at": "2026-12-20T10:00:00+00:00",
                "_ingested_at": "2026-12-20T10:05:00+00:00",
            }
        ]
    )
    transform_customers_scd2(batch_1, silver_dir, quarantine_dir, staging_root, "2026-12-20", "salt-v1")

    batch_2 = pd.DataFrame(
        [
            {
                "customer_id": "CUST_00001",
                "customer_name": "Apex Supply Co 001",
                "contact_email": "ops1@example.com",
                "delivery_address": "Bengaluru New Park",
                "segment": "B2B_MID",
                "is_active": True,
                "updated_at": "2026-12-25T10:00:00+00:00",
                "_ingested_at": "2026-12-25T10:05:00+00:00",
            }
        ]
    )
    transform_customers_scd2(batch_2, silver_dir, quarantine_dir, staging_root, "2026-12-25", "salt-v1")

    dim = pd.read_parquet(silver_dir / "dim_customer" / "dim_customer.parquet")
    cust_rows = dim[dim["customer_id"] == "CUST_00001"]
    assert len(cust_rows) == 2
    assert int(cust_rows["is_current"].sum()) == 1
    assert cust_rows.loc[cust_rows["is_current"] == False, "valid_to"].notna().all()

    first_erasure = erase_customer("CUST_00001", "GDPR_REQUEST", silver_dir, control_db, staging_root=staging_root)
    second_erasure = erase_customer("CUST_00001", "GDPR_REQUEST", silver_dir, control_db, staging_root=staging_root)

    assert first_erasure["rows_purged"] == 2
    assert second_erasure["rows_purged"] == 0

    dim_after = pd.read_parquet(silver_dir / "dim_customer" / "dim_customer.parquet")
    assert (dim_after.loc[dim_after["customer_id"] == "CUST_00001", "segment"] == TOMBSTONE_SENTINEL).all()

    with sqlite3.connect(control_db) as con:
        audit_rows = con.execute("SELECT rows_purged FROM erasure_audit_log ORDER BY executed_at").fetchall()
    assert [r[0] for r in audit_rows] == [2, 0]


def test_gold_sla_math_soft_delete_filter_and_masked_view(tmp_path: Path) -> None:
    control_db, sources_dir, bronze_dir, silver_dir, gold_dir = _setup_workspace(tmp_path)
    staging_root = tmp_path / "audit" / "_staging"
    gov_dir = tmp_path / "governance"

    sla_payload = {
        "snapshot_generated_at": "2026-12-28T00:00:00+00:00",
        "tiers": [
            {
                "carrier_id": "CAR_BLUEDART",
                "tier_name": "EXPRESS",
                "sla_hours": 48,
                "penalty_per_hour_inr": 250.0,
                "grace_minutes": 0,
            }
        ],
    }
    (sources_dir / "sla_tiers.json").write_text(json.dumps(sla_payload), encoding="utf-8")
    with sqlite3.connect(control_db) as con:
        ingest_sla_tiers_json(con, "2026-12-28", sources_dir, bronze_dir, staging_root)

    sla_df = pd.read_parquet(next((bronze_dir / "sla_tiers").rglob("*.parquet")))
    customers = pd.DataFrame(
        [
            {
                "customer_sk": "CSK_1",
                "customer_id": "CUST_00001",
                "segment": TOMBSTONE_SENTINEL,
                "is_current": True,
            }
        ]
    )
    shipments_bronze = pd.DataFrame(
        [
            {
                "shipment_id": "SHP_1",
                "customer_id": "CUST_00001",
                "carrier_id": "CAR_BLUEDART",
                "origin_hub": "MAA_H1",
                "dest_hub": "BLR_H1",
                "status": "DELIVERED",
                "created_at": "2026-12-20T00:00:00+00:00",
                "promised_delivery_at": "2026-12-22T00:00:00+00:00",
                "actual_delivery_at": "2026-12-22T02:10:00+00:00",
                "shipment_weight_kg": 100.0,
                "is_deleted": False,
                "updated_at": "2026-12-22T02:10:00+00:00",
                "_ingested_at": "2026-12-30T00:00:00+00:00",
            },
            {
                "shipment_id": "SHP_2",
                "customer_id": "CUST_MISSING",
                "carrier_id": "CAR_BLUEDART",
                "origin_hub": "MAA_H1",
                "dest_hub": "BLR_H1",
                "status": "CANCELLED",
                "created_at": "2026-12-20T00:00:00+00:00",
                "promised_delivery_at": "2026-12-22T00:00:00+00:00",
                "actual_delivery_at": None,
                "shipment_weight_kg": 50.0,
                "is_deleted": True,
                "updated_at": "2026-12-22T02:10:00+00:00",
                "_ingested_at": "2026-12-30T00:00:00+00:00",
            },
        ]
    )

    _, _, written = transform_shipments_silver(
        shipments_bronze, silver_dir, tmp_path / "quarantine", staging_root, "2026-12-28"
    )
    assert written == 2

    shipments_clean = pd.read_parquet(silver_dir / "shipments_clean" / "shipments_clean.parquet")
    dim_date = build_dim_date(shipments_clean)
    assert not dim_date.empty

    fact, mart = build_fact_and_mart(shipments_clean, customers, sla_df, pd.DataFrame())
    assert len(fact) == 1  # soft-deleted SHP_2 excluded
    assert fact.loc[0, "sla_breached"] == True
    assert fact.loc[0, "penalty_inr"] == 750.0  # ceil(2.17h) * 250

    (gold_dir / "fact_shipment_sla").mkdir(parents=True, exist_ok=True)
    (gold_dir / "mart_daily_carrier_sla").mkdir(parents=True, exist_ok=True)
    fact.to_parquet(gold_dir / "fact_shipment_sla" / "fact_shipment_sla.parquet", index=False)
    mart.to_parquet(gold_dir / "mart_daily_carrier_sla" / "mart_daily_carrier_sla.parquet", index=False)

    (silver_dir / "dim_customer").mkdir(parents=True, exist_ok=True)
    customers.to_parquet(silver_dir / "dim_customer" / "dim_customer.parquet", index=False)

    views = build_masked_views(silver_dir, gold_dir, gov_dir, staging_root=staging_root)
    assert views["vw_gold_shipment_sla_masked"] == 1

    masked_fact = pd.read_parquet(gov_dir / "views" / "vw_gold_shipment_sla_masked.parquet")
    assert "customer_id" not in masked_fact.columns
    assert masked_fact.loc[0, "customer_privacy_status"] == "ERASED_SUBJECT"