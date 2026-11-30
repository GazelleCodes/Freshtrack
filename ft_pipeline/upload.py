"""Upload a landing folder from this laptop to the Databricks landing volume.

    python -m ft_pipeline.upload --backfill            the historical extract (once)
    python -m ft_pipeline.upload --dt 2026-12-01       one nightly folder
    python -m ft_pipeline.upload --all-daily           every nightly folder in data/landing

Every folder is checked first (step 3). A BLOCKED folder is never uploaded.
Files are uploaded unchanged; `_SUCCESS` goes up LAST, just like the store export.
"""
import argparse
import io
import sys
from datetime import date
from pathlib import Path

from ft_pipeline import dbx
from ft_pipeline.validate import LANDING, validate_folder


def upload_folder(local: Path, name: str, w=None) -> int:
    """Upload every CSV in `local` to the volume folder `name`, then _SUCCESS. Returns bytes sent."""
    w = w or dbx.client()
    sent = 0
    for path in sorted(local.glob("*.csv")):
        with open(path, "rb") as f:
            w.files.upload(dbx.volume_path(name, path.name), f, overwrite=True)
        size = path.stat().st_size
        sent += size
        print(f"  {path.name:<26} {size / 1e6:6.1f} MB")
    w.files.upload(dbx.volume_path(name, "_SUCCESS"), io.BytesIO(b""), overwrite=True)
    return sent


def check_and_upload(local: Path, name: str, dt: date | None, w=None) -> bool:
    """Validate, then upload only if nothing is BLOCKED. Returns True when uploaded."""
    report = validate_folder(local, dt)
    if not report.ok:
        report.print()
        print(f"NOT uploaded: {name}")
        return False
    print(f"Uploading {name} -> {dbx.volume_path(name)}")
    sent = upload_folder(local, name, w)
    print(f"  done, {sent / 1e6:.1f} MB\n")
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Upload landing folders to Databricks.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--backfill", action="store_true")
    group.add_argument("--dt", type=date.fromisoformat)
    group.add_argument("--all-daily", action="store_true")
    args = parser.parse_args()

    client = dbx.client()
    if args.backfill:
        jobs = [(LANDING / "backfill", "backfill", None)]
    elif args.dt:
        jobs = [(LANDING / f"dt={args.dt}", f"dt={args.dt}", args.dt)]
    else:
        jobs = [(p, p.name, date.fromisoformat(p.name[3:])) for p in sorted(LANDING.glob("dt=*"))]

    ok = all([check_and_upload(local, name, dt, client) for local, name, dt in jobs])
    sys.exit(0 if ok else 1)