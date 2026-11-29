"""Generate all FreshTrack source data, as a real store export would deliver it.

What it writes (all under data/):

  landing/backfill/          One-time historical extract: every table from
                             START_DATE up to the day before go-live. Loaded once.
  landing/dt=YYYY-MM-DD/     Nightly exports from go-live onward, one folder per day,
                             with `_SUCCESS` written LAST so the pipeline knows the
                             folder is complete. (Old-habit scenario; the FreshTrack
                             scenario is generated later, day by day, by the replay.)
  simulation_truth/          True demand, lost sales and the full old-habit future.
                             For evaluation only: a real store never sees this.

Run:  python -m data_generator.generate_data            (14 daily folders)
      python -m data_generator.generate_data --daily-days 30
"""
import argparse
import shutil
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from data_generator import config
from data_generator.calendar_nl import build_calendar
from data_generator.demand import build_demand
from data_generator.store_sim import run, summary
from data_generator.weather import build_weather

LANDING = config.DATA_DIR / "landing"
TRUTH = config.DATA_DIR / "simulation_truth"

# Columns as defined in the validation rulebook (simulation-only columns are left out)
COLUMNS = {
    "sales_daily": ["sale_date", "store_id", "product_id", "units_sold", "revenue_eur",
                    "avg_price_eur", "promo_flag"],
    "inventory_snapshot": ["snapshot_date", "store_id", "product_id", "lot_id", "received_date",
                           "date_type", "expiry_date", "expiry_estimated", "qty_on_hand"],
    "deliveries": ["delivery_date", "store_id", "product_id", "lot_id", "qty_received",
                   "date_type", "expiry_date"],
    "waste_log": ["waste_date", "store_id", "product_id", "lot_id", "qty", "outcome", "reason"],
    "markdowns": ["markdown_date", "store_id", "product_id", "lot_id", "discount_pct", "units_marked"],
    "promotions": ["promo_id", "product_id", "store_id", "start_date", "end_date", "discount_pct"],
    "weather_daily": ["weather_date", "store_id", "temp_max_c", "precipitation_mm", "sunshine_hours"],
    "calendar_nl": ["cal_date", "is_holiday", "holiday_name", "store_closed"],
    "stores": ["store_id", "store_name", "city", "latitude", "longitude", "manager_email"],
    "products": ["product_id", "product_name", "category", "date_type", "shelf_life_days",
                 "case_size", "unit_cost_eur", "unit_price_eur", "weight_kg", "donatable"],
    "alert_actions": ["action_id", "alert_id", "store_id", "action", "units", "action_at",
                      "donated_before_expiry"],
}

# Which simulator output feeds which export table, and its date column
SIM_TABLES = {
    "sales_daily": ("sales", "sale_date"),
    "inventory_snapshot": ("snapshots", "snapshot_date"),
    "deliveries": ("deliveries", "delivery_date"),
    "waste_log": ("waste", "waste_date"),
    "markdowns": ("markdowns", "markdown_date"),
}


def _write(df: pd.DataFrame, table: str, folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    df.reindex(columns=COLUMNS[table]).to_csv(folder / f"{table}.csv", index=False)


def write_backfill(sources: dict, until: date, folder: Path) -> None:
    """All history up to and including `until`, one file per table."""
    for table, (sim_name, date_col) in SIM_TABLES.items():
        df = sources["sim"][sim_name]
        _write(df[df[date_col] <= until], table, folder)
    w = sources["weather"]
    _write(w[w["weather_date"] <= until], "weather_daily", folder)
    p = sources["promotions"]
    _write(p[p["start_date"] <= until + timedelta(days=14)], "promotions", folder)
    _write(sources["calendar"], "calendar_nl", folder)
    _write(sources["stores"], "stores", folder)
    _write(sources["products"], "products", folder)
    _write(pd.DataFrame(), "alert_actions", folder)
    (folder / "_SUCCESS").touch()


def write_daily(sources: dict, dt: date, folder: Path) -> None:
    """The nightly export that lands early on day `dt`.

    Yesterday's sales, waste and markdowns; today's 06:00 stock count and deliveries;
    promotions known for the next 14 days; the calendar 30 days ahead; reference tables.
    """
    yesterday = dt - timedelta(days=1)
    day_of = {"sales_daily": yesterday, "waste_log": yesterday, "markdowns": yesterday,
              "inventory_snapshot": dt, "deliveries": dt}
    for table, (sim_name, date_col) in SIM_TABLES.items():
        df = sources["sim"][sim_name]
        _write(df[df[date_col] == day_of[table]], table, folder)
    w = sources["weather"]
    _write(w[w["weather_date"] == yesterday], "weather_daily", folder)
    p = sources["promotions"]
    _write(p[(p["end_date"] >= dt) & (p["start_date"] <= dt + timedelta(days=14))], "promotions", folder)
    c = sources["calendar"]
    _write(c[(c["cal_date"] >= dt) & (c["cal_date"] <= dt + timedelta(days=30))], "calendar_nl", folder)
    _write(sources["stores"], "stores", folder)
    _write(sources["products"], "products", folder)
    _write(pd.DataFrame(), "alert_actions", folder)
    (folder / "_SUCCESS").touch()                     # written LAST: the folder is complete


def build_sources() -> dict:
    """Run every generator step and return all tables in memory."""
    calendar = build_calendar()
    weather = build_weather()
    demand, promotions = build_demand()
    sim = run(demand, calendar, config.START_DATE, config.END_DATE)
    return {
        "calendar": calendar, "weather": weather, "demand": demand,
        "promotions": promotions, "sim": sim,
        "stores": pd.read_csv(config.CONFIG_DIR / "stores.csv"),
        "products": pd.read_csv(config.CONFIG_DIR / "products.csv"),
    }


def main(daily_days: int = 14) -> None:
    t0 = time.time()
    print("Simulating 4 stores x 35 products, "
          f"{config.START_DATE} to {config.END_DATE} (old habits) ...")
    sources = build_sources()

    # Start clean so no files from an earlier run are left behind
    for folder in (LANDING, TRUTH):
        if folder.exists():
            shutil.rmtree(folder)

    last_history_day = config.GO_LIVE - timedelta(days=1)
    write_backfill(sources, last_history_day, LANDING / "backfill")

    closed = set(sources["calendar"].loc[sources["calendar"]["store_closed"], "cal_date"])
    written = 0
    dt = config.GO_LIVE
    while written < daily_days and dt <= config.END_DATE:
        if dt not in closed:
            write_daily(sources, dt, LANDING / f"dt={dt.isoformat()}")
            written += 1
        dt += timedelta(days=1)

    # Evaluation-only truth
    TRUTH.mkdir(parents=True, exist_ok=True)
    sources["demand"].to_csv(TRUTH / "true_demand.csv", index=False)
    sources["sim"]["truth"].to_csv(TRUTH / "lost_sales.csv", index=False)
    future = TRUTH / "scenario_no_action"
    for table, (sim_name, date_col) in SIM_TABLES.items():
        df = sources["sim"][sim_name]
        _write(df[df[date_col] >= config.GO_LIVE], table, future)

    # Summary
    products = sources["products"]
    sim = sources["sim"]
    def part(lo, hi):
        sub = {}
        for name, df in sim.items():
            col = [c for c in df.columns if c.endswith("_date")][0]
            sub[name] = df[(df[col] >= lo) & (df[col] <= hi)]
        return summary(sub, products)
    table = pd.DataFrame({
        "history (old habits)": part(config.START_DATE, last_history_day),
        "future (old habits)": part(config.GO_LIVE, config.END_DATE),
    })
    print(f"\nDone in {time.time() - t0:.0f} s")
    print(f"  backfill:      {LANDING / 'backfill'}")
    print(f"  daily folders: {written} (from {config.GO_LIVE})")
    print(f"  truth:         {TRUTH}\n")
    print(table.to_string())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate FreshTrack source data.")
    parser.add_argument("--daily-days", type=int, default=14,
                        help="number of nightly export folders to write after go-live")
    main(parser.parse_args().daily_days)