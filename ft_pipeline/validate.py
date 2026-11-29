"""Step 3 of the daily DAG: check a landing folder before anything is uploaded.

    python -m ft_pipeline.validate --dt 2026-12-01      one nightly folder
    python -m ft_pipeline.validate --backfill           the historical extract

BLOCK problems stop the run (exit code 1); WARN problems are reported and the run
continues. The same function is called later by Airflow.
"""
import argparse
import hashlib
import sys
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pandera.pandas as pa

from data_generator import config
from ft_pipeline.rulebook import DATE_RULES, MUST_HAVE_ROWS, SCHEMAS, TABLES

LANDING = config.DATA_DIR / "landing"
VOLUME_TOLERANCE = 0.30          # WARN when row count differs > 30% from the previous same weekday


@dataclass
class Issue:
    severity: str                # "BLOCK" or "WARN"
    table: str
    rule: str
    detail: str = ""


@dataclass
class Report:
    folder: Path
    issues: list = field(default_factory=list)
    rows: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not any(i.severity == "BLOCK" for i in self.issues)

    def add(self, severity, table, rule, detail=""):
        self.issues.append(Issue(severity, table, rule, detail))

    def print(self) -> None:
        print(f"Folder: {self.folder}")
        for table, n in self.rows.items():
            print(f"  {table:<20} {n:>9,} rows")
        if not self.issues:
            print("\nAll checks passed.")
        for i in self.issues:
            print(f"  [{i.severity}] {i.table}: {i.rule}" + (f" ({i.detail})" if i.detail else ""))
        print(f"\nResult: {'OK - safe to upload' if self.ok else 'BLOCKED - do not upload'}")


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _previous_folder(dt: date) -> Path | None:
    """The most recent earlier nightly folder in landing/, if any."""
    earlier = sorted(p for p in LANDING.glob("dt=*") if p.name < f"dt={dt.isoformat()}")
    return earlier[-1] if earlier else None


def _same_weekday_folder(dt: date) -> Path | None:
    d = dt - timedelta(days=7)
    p = LANDING / f"dt={d.isoformat()}"
    return p if p.exists() else None


def validate_folder(folder: Path, dt: date | None = None) -> Report:
    """Run every BLOCK and WARN file check on one landing folder."""
    report = Report(folder)

    # 1. Arrival: the export is only complete when _SUCCESS exists
    if not (folder / "_SUCCESS").exists():
        report.add("BLOCK", "*", "_SUCCESS marker missing: export not complete")
        return report

    # 2. Completeness and schema per table
    frames = {}
    for table in TABLES:
        path = folder / f"{table}.csv"
        if not path.exists():
            report.add("BLOCK", table, "file missing")
            continue
        df = pd.read_csv(path)
        report.rows[table] = len(df)
        expected = list(SCHEMAS[table].columns)
        if list(df.columns) != expected:
            report.add("BLOCK", table, "header does not match the rulebook",
                       f"expected {expected}, got {list(df.columns)}")
            continue
        try:
            frames[table] = SCHEMAS[table].validate(df, lazy=True)
        except pa.errors.SchemaErrors as err:
            fc = err.failure_cases
            for (col, check), grp in fc.groupby(["column", "check"], dropna=False):
                report.add("BLOCK", table, f"{col}: {check}", f"{len(grp)} rows")

    # 3. Rows: transactional tables may not be empty
    for table in MUST_HAVE_ROWS:
        if report.rows.get(table) == 0:
            report.add("BLOCK", table, "empty file")

    # 4. Foreign keys: every store and product must be known
    if "stores" in frames and "products" in frames:
        stores, products = set(frames["stores"]["store_id"]), set(frames["products"]["product_id"])
        for table, df in frames.items():
            if "store_id" in df and table not in ("stores", "promotions"):
                unknown = set(df["store_id"].dropna()) - stores
                if unknown:
                    report.add("BLOCK", table, "unknown store_id", ", ".join(sorted(unknown))[:80])
            if "product_id" in df and table != "products":
                unknown = set(df["product_id"].dropna()) - products
                if unknown:
                    report.add("BLOCK", table, "unknown product_id", ", ".join(sorted(unknown))[:80])

    # Nightly folders only (not the backfill)
    if dt is not None:
        # 5. Partition date: each table holds the right day
        for table, (col, days_back) in DATE_RULES.items():
            if table in frames and len(frames[table]):
                want = pd.Timestamp(dt - timedelta(days=days_back))
                wrong = (frames[table][col] != want).sum()
                if wrong:
                    report.add("BLOCK", table, f"{col} must be {want.date()}", f"{wrong} rows")

        # 6. Duplicate file: identical to the previous night's export
        prev = _previous_folder(dt)
        if prev and (prev / "sales_daily.csv").exists() and (folder / "sales_daily.csv").exists():
            if _checksum(prev / "sales_daily.csv") == _checksum(folder / "sales_daily.csv"):
                report.add("BLOCK", "sales_daily", "identical to previous export", prev.name)

        # 7. Volume: WARN when far from the same weekday last week
        week_ago = _same_weekday_folder(dt)
        if week_ago:
            for table in ("sales_daily", "inventory_snapshot"):
                old = len(pd.read_csv(week_ago / f"{table}.csv"))
                new = report.rows.get(table, 0)
                if old and abs(new - old) / old > VOLUME_TOLERANCE:
                    report.add("WARN", table, "row count changed more than 30% vs last week",
                               f"{old} -> {new}")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Check a landing folder against the rulebook.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--dt", type=date.fromisoformat, help="nightly folder date, e.g. 2026-12-01")
    group.add_argument("--backfill", action="store_true", help="check the historical extract")
    args = parser.parse_args()

    if args.backfill:
        rep = validate_folder(LANDING / "backfill")
    else:
        rep = validate_folder(LANDING / f"dt={args.dt.isoformat()}", args.dt)
    rep.print()
    sys.exit(0 if rep.ok else 1)