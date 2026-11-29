"""Checks on the file validation: a good folder passes, broken folders are blocked.

Each test copies a real nightly folder, breaks one thing on purpose, and expects BLOCK.
Needs generated data (python -m data_generator.generate_data); skipped otherwise.
"""
import shutil
from datetime import date

import pandas as pd
import pytest

from data_generator import config
from ft_pipeline import validate

SOURCE = config.DATA_DIR / "landing"
DT = date(2026, 12, 2)
pytestmark = pytest.mark.skipif(not (SOURCE / f"dt={DT}").exists(),
                                reason="run data_generator.generate_data first")


@pytest.fixture
def landing(tmp_path, monkeypatch):
    """A private copy of two nightly folders, so tests can break files safely."""
    for d in ("2026-12-01", "2026-12-02"):
        shutil.copytree(SOURCE / f"dt={d}", tmp_path / f"dt={d}")
    monkeypatch.setattr(validate, "LANDING", tmp_path)
    return tmp_path / f"dt={DT}"


def _edit(folder, table, change):
    path = folder / f"{table}.csv"
    df = pd.read_csv(path)
    change(df).to_csv(path, index=False)


def _blocked(folder, rule_text):
    rep = validate.validate_folder(folder, DT)
    assert not rep.ok
    assert any(rule_text in f"{i.table}: {i.rule}" for i in rep.issues), rep.issues


def test_good_folder_passes(landing):
    rep = validate.validate_folder(landing, DT)
    assert rep.ok, rep.issues


def test_missing_success_marker(landing):
    (landing / "_SUCCESS").unlink()
    _blocked(landing, "_SUCCESS")


def test_missing_file(landing):
    (landing / "deliveries.csv").unlink()
    _blocked(landing, "deliveries: file missing")


def test_wrong_header(landing):
    _edit(landing, "sales_daily", lambda df: df.rename(columns={"units_sold": "qty"}))
    _blocked(landing, "sales_daily: header")


def test_negative_sales(landing):
    def change(df):
        df.loc[0, "units_sold"] = -5
        return df
    _edit(landing, "sales_daily", change)
    _blocked(landing, "sales_daily: units_sold")


def test_unknown_date_type(landing):
    def change(df):
        df.loc[0, "date_type"] = "BEST"
        return df
    _edit(landing, "inventory_snapshot", change)
    _blocked(landing, "inventory_snapshot: date_type")


def test_unknown_store(landing):
    def change(df):
        df.loc[0, "store_id"] = "ST99"
        return df
    _edit(landing, "sales_daily", change)
    _blocked(landing, "unknown store_id")


def test_sales_from_the_wrong_day(landing):
    _edit(landing, "sales_daily", lambda df: df.assign(sale_date="2026-11-01"))
    _blocked(landing, "sale_date must be 2026-12-01")


def test_same_file_as_yesterday(landing):
    shutil.copy(landing.parent / "dt=2026-12-01" / "sales_daily.csv", landing / "sales_daily.csv")
    _blocked(landing, "identical to previous export")