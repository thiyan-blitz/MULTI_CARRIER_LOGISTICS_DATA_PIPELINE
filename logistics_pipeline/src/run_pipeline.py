from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path


@dataclass
class StageResult:
    stage: str
    run_date: str
    status: str
    exit_code: int
    duration_sec: float
    command: list[str]
    error: str | None = None


def build_lookback_dates(anchor_date: date, lookback_days: int) -> list[str]:
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least 1")
    start_date = anchor_date - timedelta(days=lookback_days - 1)
    return [
        (start_date + timedelta(days=offset)).isoformat()
        for offset in range(lookback_days)
    ]


def run_stage(
    stage: str,
    run_date: str,
    cmd: list[str],
    repo_root: Path,
    dry_run: bool = False,
) -> StageResult:
    start = time.perf_counter()
    if dry_run:
        print(f"[DRY-RUN] {stage} ({run_date}): {' '.join(cmd)}")
        return StageResult(
            stage=stage,
            run_date=run_date,
            status="DRY_RUN",
            exit_code=0,
            duration_sec=0.0,
            command=cmd,
        )

    env = os.environ.copy()
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(repo_root) if not existing_pp else f"{repo_root}{os.pathsep}{existing_pp}"

    print(f"[START] {stage} ({run_date})")
    proc = subprocess.run(cmd, cwd=repo_root, env=env, text=True)
    elapsed = round(time.perf_counter() - start, 2)

    if proc.returncode != 0:
        msg = f"{stage} failed for {run_date} with exit code {proc.returncode}"
        print(f"[FAIL]  {msg} ({elapsed}s)")
        return StageResult(
            stage=stage,
            run_date=run_date,
            status="FAILED",
            exit_code=proc.returncode,
            duration_sec=elapsed,
            command=cmd,
            error=msg,
        )

    print(f"[OK]    {stage} ({run_date}) in {elapsed}s")
    return StageResult(
        stage=stage,
        run_date=run_date,
        status="SUCCESS",
        exit_code=0,
        duration_sec=elapsed,
        command=cmd,
    )


def write_summary_report(
    audit_dir: Path,
    run_date: str,
    window_dates: list[str],
    overall_status: str,
    exit_code: int,
    started_at: str,
    finished_at: str,
    stages: list[StageResult],
) -> Path:
    runs_dir = audit_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report_path = runs_dir / f"pipeline_summary_{run_date}_{stamp}.json"

    payload = {
        "run_date": run_date,
        "lookback_window": window_dates,
        "overall_status": overall_status,
        "exit_code": exit_code,
        "started_at_utc": started_at,
        "finished_at_utc": finished_at,
        "stages": [asdict(s) for s in stages],
    }
    report_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return report_path


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Orchestrate Bronze, Silver, Gold, masked views, and lookback backfills."
    )
    parser.add_argument("--run-date", type=str, required=True, help="Anchor run date (YYYY-MM-DD)")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=3,
        help="Sliding window size in days including --run-date (default: 3)",
    )
    parser.add_argument("--overlap-minutes", type=int, default=15)
    parser.add_argument("--control-db", type=Path, default=Path("data/audit/logistics_control.sqlite"))
    parser.add_argument("--sources-dir", type=Path, default=Path("data/sources"))
    parser.add_argument("--bronze-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--silver-dir", type=Path, default=Path("data/silver"))
    parser.add_argument("--gold-dir", type=Path, default=Path("data/gold"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--governance-dir", type=Path, default=Path("data/governance"))
    parser.add_argument("--skip-init", action="store_true", help="Skip SQLite control DB initialization")
    parser.add_argument("--skip-views", action="store_true", help="Skip masked reporting view generation")
    parser.add_argument("--dry-run", action="store_true", help="Print commands without executing")
    args = parser.parse_args()

    try:
        anchor_date = date.fromisoformat(args.run_date)
        window_dates = build_lookback_dates(anchor_date, args.lookback_days)
    except ValueError as exc:
        print(f"[ERROR] Invalid date/window arguments: {exc}", file=sys.stderr)
        return 2

    repo_root = Path(__file__).resolve().parent.parent
    py = sys.executable
    started_at = datetime.now(timezone.utc).isoformat()
    stages: list[StageResult] = []
    exit_code = 0

    def execute(stage: str, run_date: str, cmd: list[str]) -> bool:
        nonlocal exit_code
        result = run_stage(stage, run_date, cmd, repo_root=repo_root, dry_run=args.dry_run)
        stages.append(result)
        if result.exit_code != 0:
            exit_code = 1
            return False
        return True

    if not args.skip_init:
        ok = execute(
            stage="init_control_sqlite",
            run_date=args.run_date,
            cmd=[py, "src/init_control_sqlite.py", "--db-path", str(args.control_db)],
        )
        if not ok:
            return finish(args, window_dates, stages, started_at, exit_code)

    # 1. Bronze incremental ingestion across the lookback window
    for dt in window_dates:
        ok = execute(
            stage="bronze_ingestion",
            run_date=dt,
            cmd=[
                py,
                "-m",
                "src.ingestion.ingest_to_bronze",
                "--run-date",
                dt,
                "--control-db",
                str(args.control_db),
                "--sources-dir",
                str(args.sources_dir),
                "--bronze-dir",
                str(args.bronze_dir),
                "--quarantine-dir",
                str(args.quarantine_dir),
                "--overlap-minutes",
                str(args.overlap_minutes),
            ],
        )
        if not ok:
            return finish(args, window_dates, stages, started_at, exit_code)

    # 2. Silver deduplication, PII hashing, quarantine, and SCD Type 2
    ok = execute(
        stage="silver_transform",
        run_date=args.run_date,
        cmd=[
            py,
            "src/transformations/bronze_to_silver.py",
            "--run-date",
            args.run_date,
            "--control-db",
            str(args.control_db),
            "--bronze-dir",
            str(args.bronze_dir),
            "--silver-dir",
            str(args.silver_dir),
            "--quarantine-dir",
            str(args.quarantine_dir),
        ],
    )
    if not ok:
        return finish(args, window_dates, stages, started_at, exit_code)

    # 3. Gold star schema and daily SLA marts
    ok = execute(
        stage="gold_transform",
        run_date=args.run_date,
        cmd=[
            py,
            "src/transformations/silver_to_gold.py",
            "--run-date",
            args.run_date,
            "--control-db",
            str(args.control_db),
            "--silver-dir",
            str(args.silver_dir),
            "--gold-dir",
            str(args.gold_dir),
        ],
    )
    if not ok:
        return finish(args, window_dates, stages, started_at, exit_code)

    # 4. Masked reporting views (preserves prior GDPR/DPDP tombstones)
    if not args.skip_views:
        execute(
            stage="governance_masked_views",
            run_date=args.run_date,
            cmd=[
                py,
                "src/governance/erasure_and_views.py",
                "--control-db",
                str(args.control_db),
                "--silver-dir",
                str(args.silver_dir),
                "--gold-dir",
                str(args.gold_dir),
                "--governance-dir",
                str(args.governance_dir),
                "--build-views",
            ],
        )

    return finish(args, window_dates, stages, started_at, exit_code)


def finish(
    args: argparse.Namespace,
    window_dates: list[str],
    stages: list[StageResult],
    started_at: str,
    exit_code: int,
) -> int:
    finished_at = datetime.now(timezone.utc).isoformat()
    overall_status = "SUCCESS" if exit_code == 0 else "FAILED"
    report_path = write_summary_report(
        audit_dir=args.control_db.parent,
        run_date=args.run_date,
        window_dates=window_dates,
        overall_status=overall_status,
        exit_code=exit_code,
        started_at=started_at,
        finished_at=finished_at,
        stages=stages,
    )

    total_sec = round(sum(s.duration_sec for s in stages), 2)
    print("\n=== Pipeline Summary ===")
    print(f"Anchor Date : {args.run_date}")
    print(f"Lookback    : {', '.join(window_dates)}")
    print(f"Status      : {overall_status} (exit_code={exit_code})")
    print(f"Duration    : {total_sec}s")
    print(f"Report File : {report_path}")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
