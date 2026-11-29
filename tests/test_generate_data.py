"""Checks on the export files: right tables, right columns, right days, _SUCCESS last."""
from datetime import date

import pandas as pd
import pytest

from data_generator import config
from data_generator.calendar_nl import build_calendar
from data_generator.demand import build_demand
from data_generator.generate_data import COLUMNS, write_backfill, write_daily
from data_generator.store_sim import run
from data_generator.weather import CACHE_FILE, build_weather

pytestmark = pytest.mark.skipif(not CACHE_FILE.exists(), reason="run data_generator.weather first")

DT = date(2026, 1, 15)


@pytest.fixture(scope="module")
def sources():
    calendar = build_calendar()
    demand, promotions = build_demand()
    sim = run(demand, calendar, date(2026, 1, 1), date(2026, 1, 20),
              store_ids=["ST01"], product_ids=["P01", "P21"])
    return {"calendar": calendar, "weather": build_weather(), "promotions": promotions, "sim": sim,
            "stores": pd.read_csv(config.CONFIG_DIR / "stores.csv"),
            "products": pd.read_csv(config.CONFIG_DIR / "products.csv")}


def test_daily_folder_is_complete(sources, tmp_path, monkeypatch):
    folder = tmp_path / f"dt={DT}"

    # Check the ORDER of writing without relying on file timestamps (unreliable on Windows):
    # while each table is written, the _SUCCESS marker must not exist yet.
    from data_generator import generate_data
    real_write = generate_data._write

    def checking_write(df, table, out):
        assert not (out / "_SUCCESS").exists(), f"_SUCCESS existed before {table} was written"
        real_write(df, table, out)

    monkeypatch.setattr(generate_data, "_write", checking_write)
    write_daily(sources, DT, folder)

    files = {f.name for f in folder.iterdir()}
    assert files == {f"{t}.csv" for t in COLUMNS} | {"_SUCCESS"}       # 11 tables + marker


def test_daily_folder_has_the_right_days_and_columns(sources, tmp_path):
    folder = tmp_path / f"dt={DT}"
    write_daily(sources, DT, folder)
    sales = pd.read_csv(folder / "sales_daily.csv")
    snap = pd.read_csv(folder / "inventory_snapshot.csv")
    assert list(sales.columns) == COLUMNS["sales_daily"]
    assert set(sales["sale_date"]) == {"2026-01-14"}                  # yesterday's sales
    assert set(snap["snapshot_date"]) == {"2026-01-15"}               # today's 06:00 count
    products = pd.read_csv(folder / "products.csv")
    assert "base_daily_demand" not in products.columns                # simulation-only column


def test_backfill_stops_before_go_live(sources, tmp_path):
    write_backfill(sources, date(2026, 1, 10), tmp_path)
    sales = pd.read_csv(tmp_path / "sales_daily.csv")
    assert sales["sale_date"].max() <= "2026-01-10"
    assert (tmp_path / "_SUCCESS").exists()