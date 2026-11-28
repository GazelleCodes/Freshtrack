"""Checks on the demand model.

Needs the weather file from step 2b (python -m data_generator.weather);
skipped when it is missing, e.g. on GitHub Actions.
"""
from datetime import date

import pandas as pd
import pytest

from data_generator.demand import build_demand
from data_generator.weather import CACHE_FILE

pytestmark = pytest.mark.skipif(not CACHE_FILE.exists(), reason="run data_generator.weather first")


@pytest.fixture(scope="module")
def demand():
    d, promos = build_demand()
    d["month"] = pd.to_datetime(d["demand_date"]).dt.month
    return d, promos


def test_one_row_per_day_store_product(demand):
    d, _ = demand
    assert len(d) == 1277 * 4 * 35
    assert not d.duplicated(["demand_date", "store_id", "product_id"]).any()
    assert (d["true_demand"] >= 0).all()


def test_no_demand_when_stores_are_closed(demand):
    d, _ = demand
    assert d.loc[d["demand_date"] == date(2025, 12, 25), "true_demand"].sum() == 0


def test_seasons_and_promotions_move_demand(demand):
    d, promos = demand
    straw = d[d["product_id"] == "P01"]
    assert straw.loc[straw["month"] == 6, "expected_demand"].mean() > \
           2 * straw.loc[straw["month"] == 1, "expected_demand"].mean()
    soup = d[d["product_id"] == "P35"]
    assert soup.loc[soup["month"] == 1, "expected_demand"].mean() > \
           soup.loc[soup["month"] == 7, "expected_demand"].mean()
    assert len(promos) > 0
    assert d.loc[d["promo_flag"], "discount_pct"].between(20, 35).all()


def test_same_seed_gives_same_data(demand):
    d, _ = demand
    again, _ = build_demand()
    assert (again["true_demand"].to_numpy() == d["true_demand"].to_numpy()).all()