"""Checks on the reference data in config/ (rulebook: products and stores)."""
from pathlib import Path

import pandas as pd
import yaml

CONFIG = Path(__file__).resolve().parents[1] / "config"


def test_products_follow_rulebook():
    p = pd.read_csv(CONFIG / "products.csv")
    assert len(p) == 35
    assert p["product_id"].is_unique
    assert set(p["date_type"]) <= {"TGT", "THT", "NONE"}
    assert (p["shelf_life_days"].between(1, 30)).all()
    assert (p["case_size"] > 0).all()
    assert (p["unit_cost_eur"] > 0).all()
    assert (p["unit_price_eur"] >= p["unit_cost_eur"]).all()
    assert (p["weight_kg"] > 0).all()
    # NONE (no printed date) is only for loose fruit and vegetables
    assert set(p.loc[p["date_type"] == "NONE", "category"]) <= {"fruit", "vegetables"}


def test_stores_follow_rulebook():
    s = pd.read_csv(CONFIG / "stores.csv")
    assert len(s) == 4
    assert s["store_id"].is_unique
    assert s["manager_email"].str.contains("@").all()
    assert s["latitude"].between(50.7, 53.6).all()   # inside the Netherlands
    assert s["longitude"].between(3.3, 7.3).all()


def test_risk_thresholds_are_consistent():
    r = yaml.safe_load((CONFIG / "risk.yml").read_text())
    assert r["high"]["max_days_left"] < r["medium"]["max_days_left"]
    assert r["high"]["min_surplus_units"] > r["medium"]["min_surplus_units"]
    assert 0 < r["shoppers"]["customer_fifo_share"] <= 1
    assert r["alerts"]["max_per_store_per_day"] == 10
