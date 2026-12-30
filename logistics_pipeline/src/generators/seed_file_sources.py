from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import datetime,timedelta,timezone,date
from pathlib import Path

def write_sla_tiers(output_path: Path) -> None:
    output_path.parent.mkdir(parents=True,exist_ok=True)
    payload={
        "snapshot_generated_at": datetime.now(timezone.utc).isoformat(),
        "tiers": [
            {
                "carrier_id": "CAR_BLUEDART",
                "tier_name": "EXPRESS_AIR_SURFACE",
                "sla_hours": 48,
                "penalty_per_hour_inr": 250.0,
                "grace_minutes": 30,
            },
            {
                "carrier_id": "CAR_BLUEDART",
                "tier_name": "EXPRESS_SURFACE",
                "sla_hours": 72,
                "penalty_per_hour_inr": 175.0,
                "grace_minutes": 60,
            },
            {
                "carrier_id": "CAR_DELHIVERY",
                "tier_name": "STANDARD_SURFACE",
                "sla_hours": 96,
                "penalty_per_hour_inr": 120.0,
                "grace_minutes": 120,
            },
            {
                "carrier_id": "CAR_GATI",
                "tier_name": "SURFACE_ECONOMY",
                "sla_hours": 96,
                "penalty_per_hour_inr": 120.0,
                "grace_minutes": 120,
            },
            {
                "carrier_id": "CAR_SAFEEX",
                "tier_name": "PRIORITY_EXPRESS",
                "sla_hours": 60,
                "penalty_per_hour_inr": 200.0,
                "grace_minutes": 45,
            },
        ],
    }
    output_path.write_text(json.dumps(payload,indent=2),encoding="utf-8")

def write_carrier_scans_csv(
        output_path:Path,
        run_date: date,
        shipment_count: int,
        rng: random.Randome,
        duplicate_rate: float=0.05,
        late_scan_count:int =5,
        schema_drift: bool=False,
)-> int:

    output_path.parent.mkdir(parents=True,exist_ok=True)
    hubs=["MAA_H1","BLR_h1","BOM_H1","PNQ_H1","HYD_H1","DEL_H1"]
    statuses=["PICKED_UP","IN_TRANSIT","OUT_FOR_DELIVERY","DELIVERED"]

    base_day= datetime(run_date.year,run_date.month,run_date.day,1,0,tzinfo=timezone.utc)
    rows: list[dict[str,object]]=[]
    for i in range(1,shipment_count+1):
        sid=f"SHP_{i:07d}"
        event_ts=base_day+timedelta(minutes=rng.randint(0,1200))
        rows.append(
        {
            "scan_id": f"SCN_{run_date.strftime('%Y%m%d')}_{i:07d}",
            "shipment_id": sid,
            "event_timestamp": event_ts.isoformat(),
            "status": rng.choice(statuses),
            "hub_code":rng.choice(hubs),
        }
    )

    dup_total=int(len(rows)*duplicate_rate)
    for _ in range(dup_total):
        rows.append(dict(rng.choice(rows)))

    late_date=run_date-timedelta(days=2)
    for j in range(1,late_scan_count+1):
        late_ts=datetime(late_date.year,late_date.month,late_date.day,14,0,tzinfo=timezone.utc)
        rows.append(
            {
                "scan_id": f"SCN_LATE_{run_date.strftime('%Y%m%d')}_{j:04d}",
                "shipment_id": f"SHP_{rng.randint(1,max(1,shipment_count)):07d}",
                "event_timestamp": late_ts.isoformat(),
                "status": "DELIVERED",
                "hub_code": rng.choice(hubs),
            }
        )

    fieldnames=["scan_id","shipment_id","event_timestamp","status","hub_code"]
    if schema_drift:
        fieldnames=["shipment_id","event_timestamp","status","facility_code"]
        drifted_rows=[
            {
                "shipment_id":r["shipment_id"],
                "event_timestamp": r["event_timestamp"],
                "status": r["status"],
                "facility_code": r["hub_code"],
            }
            for r in rows
        ]
        rows_to_write=drifted_rows
    else:
        rows_to_write=rows

    with output_path.open("w",newline="",encoding="utf-8") as f:
        writer=csv.DictWriter(f,fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows_to_write)

    return len(rows_to_write)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate carrier CSV drops and SLA JSON snapshot.")
    parser.add_argument("--run-date", type=str, default=date.today().isoformat(), help="YYYY-MM-DD")
    parser.add_argument("--shipments", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sources-dir", type=Path, default=Path("data/sources"))
    parser.add_argument("--duplicate-rate", type=float, default=0.05)
    parser.add_argument("--late-scans", type=int, default=5)
    parser.add_argument("--schema-drift", action="store_true", help="Emit renamed/missing CSV columns")
    args = parser.parse_args()

    run_date = date.fromisoformat(args.run_date)
    rng = random.Random(args.seed)

    sla_path = args.sources_dir / "sla_tiers.json"
    scans_path = args.sources_dir / f"carrier_scans_{run_date.isoformat()}.csv"

    write_sla_tiers(sla_path)
    scan_rows = write_carrier_scans_csv(
        output_path=scans_path,
        run_date=run_date,
        shipment_count=args.shipments,
        rng=rng,
        duplicate_rate=args.duplicate_rate,
        late_scan_count=args.late_scans,
        schema_drift=args.schema_drift,
    )

    print(f"Wrote {sla_path} and {scans_path} ({scan_rows} rows, schema_drift={args.schema_drift}).")


if __name__ == "__main__":
    main()