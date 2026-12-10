"""Plant a few realistic data problems in one nightly export, to show the data-quality checks working.

    python scripts/inject_quality_issues.py --dt 2026-12-02

Real store exports are never perfect. This changes 4 rows in data/landing/dt=<date>/ so that
each one breaks a WARN rule (the row is still loaded, but flagged in silver.quarantine):

    sales_daily      a price far below list price          (till error)
    weather_daily    48.5 C in December                    (sensor error)
    deliveries       a quantity that is not whole cases    (typing error at the back door)
    waste_log        a waste reason that is not on the list

None of them breaks a BLOCK rule, so the morning run still goes ahead and the alerts still go out.
Safe to run twice: a marker file stops it from changing the same folder again.
Run it BEFORE that day's 06:00 run (today: dt=2026-12-02 for tomorrow morning).
"""
import argparse
import sys
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ft_pipeline.validate import LANDING, validate_folder  # noqa: E402

MARKER = "_QUALITY_ISSUES_INJECTED"


def inject(folder: Path) -> list[str]:
    done = []

    sales = pd.read_csv(folder / "sales_daily.csv", dtype=str)
    i = sales.index[(sales["store_id"] == "ST02") & (sales["units_sold"].astype(int) > 0)][4]
    units = int(sales.at[i, "units_sold"])
    sales.at[i, "avg_price_eur"] = "0.15"
    sales.at[i, "revenue_eur"] = f"{units * 0.15:.2f}"
    sales.to_csv(folder / "sales_daily.csv", index=False, lineterminator="\n")   # keep Unix line endings like the export
    done.append(f"sales_daily: {sales.at[i, 'store_id']} {sales.at[i, 'product_id']} price set to EUR 0.15")

    weather = pd.read_csv(folder / "weather_daily.csv", dtype=str)
    j = weather.index[weather["store_id"] == "ST03"][0]
    weather.at[j, "temp_max_c"] = "48.5"
    weather.to_csv(folder / "weather_daily.csv", index=False, lineterminator="\n")   # keep Unix line endings like the export
    done.append("weather_daily: ST03 temperature set to 48.5 C")

    deliveries = pd.read_csv(folder / "deliveries.csv", dtype=str)
    if len(deliveries):
        k = deliveries.index[0]
        deliveries.at[k, "qty_received"] = str(int(deliveries.at[k, "qty_received"]) + 3)
        deliveries.to_csv(folder / "deliveries.csv", index=False, lineterminator="\n")   # keep Unix line endings like the export
        done.append(f"deliveries: lot {deliveries.at[k, 'lot_id']} quantity +3 (not whole cases)")

    waste = pd.read_csv(folder / "waste_log.csv", dtype=str)
    if len(waste):
        waste.at[waste.index[0], "reason"] = "fell behind the shelf"
        waste.to_csv(folder / "waste_log.csv", index=False, lineterminator="\n")   # keep Unix line endings like the export
        done.append("waste_log: reason 'fell behind the shelf' (not an allowed reason)")
    return done


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Plant WARN-level data problems in one nightly export.")
    parser.add_argument("--dt", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    folder = LANDING / f"dt={args.dt}"
    if not (folder / "_SUCCESS").exists():
        sys.exit(f"{folder} is not a complete export")
    if (folder / MARKER).exists():
        print(f"Already done for {folder.name}; nothing changed.")
        sys.exit(0)

    for line in inject(folder):
        print("  planted:", line)
    (folder / MARKER).write_text("rows changed by scripts/inject_quality_issues.py\n")

    report = validate_folder(folder, args.dt)
    report.print()
    print("\nStill loadable (no BLOCK)." if report.ok else "\nWARNING: this folder is now BLOCKED.")