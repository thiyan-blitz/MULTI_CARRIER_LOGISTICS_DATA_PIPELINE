from __future__ import annotations

import argparse
import os
import random
from datetime import timedelta
from seed_postgres import get_conninfo
import psycopg


"""def get_conninfo() -> str:
    return (
        f"host={os.getenv('PG_HOST', 'localhost')} "
        f"port={os.getenv('PG_PORT', '5432')} "
        f"dbname={os.getenv('PG_DB', 'logistics_dev')} "
        f"user={os.getenv('PG_USER', 'postgres')} "
        f"password={os.getenv('PG_PASSWORD', 'postgres')}"
    )"""


def apply_address_changes(conn: psycopg.Connection, count: int, rng: random.Random) -> int:
    new_addresses = [
        "Ambattur Industrial Estate, Chennai, TN 600058",
        "Electronic City Phase 1, Bengaluru, KA 560100",
        "TTC Industrial Area, Navi Mumbai, MH 400705",
        "Hinjawadi Phase 2, Pune, MH 411057",
        "Gachibowli Logistics Park, Hyderabad, TS 500032",
    ]
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT customer_id
            FROM logistics_src.customers
            WHERE is_active = TRUE
            ORDER BY customer_id
            LIMIT 500
            """
        )
        candidates = [r[0] for r in cur.fetchall()]
        chosen = rng.sample(candidates, k=min(count, len(candidates)))

        updates = [(rng.choice(new_addresses), cid) for cid in chosen]
        cur.executemany(
            """
            UPDATE logistics_src.customers
            SET delivery_address = %s
            WHERE customer_id = %s
            """,
            updates,
        )
    return len(updates)


def apply_late_deliveries(conn: psycopg.Connection, count: int, delay_hours: int) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH target AS (
                SELECT shipement_id, promised_delivery_at
                FROM logistics_src.shipments
                WHERE status IN ('IN_TRANSIT', 'DELIVERED')
                  AND is_deleted = FALSE
                ORDER BY shipement_id
                LIMIT %s
            )
            UPDATE logistics_src.shipments s
            SET status = 'DELIVERED',
                actual_delivery_at = t.promised_delivery_at + (%s * INTERVAL '1 hour')
            FROM target t
            WHERE s.shipement_id = t.shipement_id
            RETURNING s.shipement_id
            """,
            (count, delay_hours),
        )
        return len(cur.fetchall())


def apply_soft_deletes(conn: psycopg.Connection, count: int) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH target AS (
                SELECT shipement_id
                FROM logistics_src.shipments
                WHERE is_deleted = FALSE
                  AND status = 'CANCELLED'
                ORDER BY shipement_id
                LIMIT %s
            )
            UPDATE logistics_src.shipments s
            SET is_deleted = TRUE
            FROM target t
            WHERE s.shipement_id = t.shipement_id
            RETURNING s.shipement_id
            """,
            (count,),
        )
        return len(cur.fetchall())


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject realistic chaos updates into PostgreSQL.")
    parser.add_argument("--address-changes", type=int, default=15)
    parser.add_argument("--late-deliveries", type=int, default=25)
    parser.add_argument("--late-delay-hours", type=int, default=36)
    parser.add_argument("--soft-deletes", type=int, default=5)
    parser.add_argument("--seed", type=int, default=101)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    with psycopg.connect(get_conninfo()) as conn:
        addr_n = apply_address_changes(conn, args.address_changes, rng)
        late_n = apply_late_deliveries(conn, args.late_deliveries, args.late_delay_hours)
        del_n = apply_soft_deletes(conn, args.soft_deletes)
        conn.commit()

    print(
        f"Chaos applied -> address_changes={addr_n}, "
        f"late_deliveries={late_n} (+{args.late_delay_hours}h), soft_deletes={del_n}"
    )


if __name__ == "__main__":
    main()