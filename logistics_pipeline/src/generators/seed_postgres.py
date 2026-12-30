from __future__ import annotations

import argparse
import os
import random
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from pathlib import Path
from dotenv import load_dotenv
import psycopg

load_dotenv()

def get_conninfo() -> str:
    return (
          f"host={os.getenv('PG_HOST', 'localhost')} \n" 
          f"port={os.getenv('PG_PORT', '5432')} \n"
          f"dbname={os.getenv('PG_DB', 'log')} \n"
          f"user={os.getenv('PG_USER', 'postgres')} \n"
          f"password={os.getenv('PG_PASSWORD', 'postgres')} \n"

    )

def apply_schema(conn: psycopg.Connection, schema_path: Path) -> None:
    sql=schema_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
def seed_carriers(conn: psycopg.Connection) -> list[str]:
    carriers=[
        ("CAR_BLUEDART", "BlueDart B2B", 48,Decimal("250.00")),
        ("CAR_DELHIVERY", "Delhivery Freight", 72, Decimal("175.00")),
        ("CAR_GATI", "Gati Surface", 96, Decimal("120.00")),
        ("CAR_SAFEEX", "Safexpress Express", 60, Decimal("200.00")),
    ]
    sql="""
    INSERT INTO logistics_src.carriers(
        carrier_id,carrier_name, sla_hours_default, penalty_per_hour_inr)
    VALUES (%s,%s,%s,%s)
    ON CONFLICT (carrier_id) DO UPDATE SET
        carrier_name=EXCLUDED.carrier_name,
        sla_hours_default=EXCLUDED.sla_hours_default,
        penalty_per_hour_inr=EXCLUDED.penalty_per_hour_inr;
    """
    with conn.cursor() as cur:
        cur.executemany(sql, carriers)
        return [c[0] for c in carriers]

def seed_customers(conn: psycopg.Connection, count: int, rng: random.Random) -> list[str]:
    cities = [
        ("Chennai", "Guindy Industrial Estate, Chennai, TN 600032"),
        ("Bengaluru", "Peenya Phase 2, Bengaluru, KA 560058"),
        ("Mumbai", "MIDC Andheri East, Mumbai, MH 400093"),
        ("Pune", "Chakan MIDC Phase 1, Pune, MH 410501"),
        ("Hyderabad", "Balangar Industrial Area, Hyderabad, TS 500037"),
        ("Delhi NCR", "Okhla Phase 3, New Delhi, DL 110020"),
    ]
    segments = ["B2B_ENTERPRISE", "B2B_MID", "B2B_SMB"]
    base_ts = datetime.now(timezone.utc) - timedelta(days=10)

    rows = []
    customer_ids = []
    for i in range(1, count + 1):
        cid = f"CUST_{i:05d}"
        customer_ids.append(cid)
        _, addr = rng.choice(cities)
        created = base_ts + timedelta(minutes=i * 5)
        rows.append(
            (
                cid,
                f"Apex Supply Co {i:03d}",
                f"ops{i:03d}@apexsupply.example.com",
                addr,
                rng.choice(segments),
                True,
                created,
                created,
            )
        )

    sql = """
    INSERT INTO logistics_src.customers (
        customer_id, customer_name, contact_email, delivery_address,
        segment, is_active, created_at, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (customer_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    return customer_ids


def seed_shipments(
    conn: psycopg.Connection,
    count: int,
    customer_ids: list[str],
    carrier_ids: list[str],
    rng: random.Random,
) -> None:
    hubs = ["MAA_H1", "BLR_H1", "BOM_H1", "PNQ_H1", "HYD_H1", "DEL_H1"]
    now = datetime.now(timezone.utc)
    sla_hours_map = {
        "CAR_BLUEDART": 48,
        "CAR_DELHIVERY": 72,
        "CAR_GATI": 96,
        "CAR_SAFEEX": 60,
    }

    rows = []
    for i in range(1, count + 1):
        sid = f"SHP_{i:07d}"
        cid = rng.choice(customer_ids)
        carrier = rng.choice(carrier_ids)
        origin = rng.choice(hubs)
        dest = rng.choice([h for h in hubs if h != origin])

        age_days = rng.randint(1, 9)
        created_at = now - timedelta(days=age_days, hours=rng.randint(0, 12))
        promised_at = created_at + timedelta(hours=sla_hours_map[carrier])

        roll = rng.random()
        if roll < 0.65:
            status = "DELIVERED"
            actual_at = promised_at + timedelta(hours=rng.randint(-6, 4))
        elif roll < 0.85:
            status = "IN_TRANSIT"
            actual_at = None
        elif roll < 0.93:
            status = "RETURNED"
            actual_at = promised_at + timedelta(hours=rng.randint(2, 18))
        else:
            status = "CANCELLED"
            actual_at = None

        weight = Decimal(str(round(rng.uniform(5.0, 850.0), 2)))
        rows.append(
            (
                sid,
                cid,
                carrier,
                origin,
                dest,
                status,
                promised_at,
                actual_at,
                weight,
                False,
                created_at,
                created_at,
            )
        )

    sql = """
    INSERT INTO logistics_src.shipments (
        shipement_id, customer_id, carrier_id, original_hub, dest_hub,
        status, promised_delivery_at, actual_delivery_at, shipment_weight_kg,
        is_deleted, created_at, updated_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (shipement_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed PostgreSQL logistics source tables.")
    parser.add_argument("--customers", type=int, default=200)
    parser.add_argument("--shipments", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--schema-file", type=Path, default=Path("sql/postgres_source_schema.sql"))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    with psycopg.connect(get_conninfo()) as conn:
        if args.schema_file.exists():
            apply_schema(conn, args.schema_file)
        carrier_ids = seed_carriers(conn)
        customer_ids = seed_customers(conn, args.customers, rng)
        seed_shipments(conn, args.shipments, customer_ids, carrier_ids, rng)
        conn.commit()

    print(f"Seeded {len(carrier_ids)} carriers, {args.customers} customers, {args.shipments} shipments.")


if __name__ == "__main__":
    main()

