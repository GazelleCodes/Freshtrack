"""Checks on the demand forecast, with a small made-up history (fast, no Databricks)."""
from datetime import date

import numpy as np
import pandas as pd
import pytest

from ft_pipeline import forecast as fc

START, RUN = date(2025, 1, 1), date(2026, 5, 1)


@pytest.fixture(scope="module")
def panel():
    rng = np.random.default_rng(1)
    dates = pd.date_range(START, "2026-06-30")
    calendar = pd.DataFrame({"cal_date": dates, "is_holiday": False,
                             "store_closed": dates == pd.Timestamp("2026-04-05")})   # one closed Sunday
    rows = []
    for store in ["ST01", "ST02"]:
        for product, base in [("P01", 20), ("P02", 5)]:
            for d in dates[dates < pd.Timestamp(RUN)]:
                mean = base * (1.5 if d.weekday() == 5 else 1.0)          # busy Saturdays
                rows.append((d.date(), store, product, int(rng.poisson(mean)), False))
    sales = pd.DataFrame(rows, columns=["sale_date", "store_id", "product_id", "units_sold", "promo_flag"])
    sales = sales[sales["sale_date"] != date(2026, 4, 5)]
    products = pd.DataFrame({"product_id": ["P01", "P02"], "category": ["fruit", "dairy"]})
    promotions = pd.DataFrame(columns=["product_id", "store_id", "start_date", "end_date", "discount_pct"])
    weather = pd.DataFrame({"weather_date": [], "store_id": [], "temp_max_c": [], "precipitation_mm": []})
    return fc.build_panel(sales, calendar, promotions, products, weather)


def test_closed_days_are_zero_and_flagged(panel):
    closed = panel[panel["date"] == "2026-04-05"]
    assert closed["closed"].all() and (closed["units"] == 0).all()


def test_features_only_use_the_past(panel):
    feats = fc.make_features(panel, horizons=[3])
    row = feats[(feats["store_id"] == "ST01") & (feats["product_id"] == "P01")
                & (feats["date"] == "2026-03-20")].iloc[0]
    # horizon 3: run_date = 18 March, so the last 7 known days are 11-17 March
    s = panel[(panel["store_id"] == "ST01") & (panel["product_id"] == "P01")].set_index("date")["units"]
    assert row["mean_7d"] == pytest.approx(s["2026-03-11":"2026-03-17"].mean())


def test_forecast_is_14_days_for_every_store_and_product(panel):
    out, _ = fc.forecast(panel, RUN)
    assert len(out) == 2 * 2 * 14
    assert sorted(out["horizon"].unique()) == list(range(1, 15))
    assert (out["forecast_units"] >= 0).all() and out["method"].eq("ml_hgb").all()


def test_forecast_ignores_sales_from_run_date_onward(panel):
    """Sales on or after run_date must not change the forecast (no peeking into the future)."""
    out1, _ = fc.forecast(panel, RUN)
    peeked = panel.copy()
    peeked.loc[peeked["date"] >= pd.Timestamp(RUN), "units"] = 999.0
    out2, _ = fc.forecast(peeked, RUN)
    assert np.allclose(out1["forecast_units"], out2["forecast_units"])


def test_model_learns_busy_saturdays(panel):
    out, _ = fc.forecast(panel, RUN)
    p01 = out[(out["store_id"] == "ST01") & (out["product_id"] == "P01")]
    sat = p01[pd.to_datetime(p01["target_date"]).dt.day_of_week == 5]["forecast_units"].mean()
    other = p01[pd.to_datetime(p01["target_date"]).dt.day_of_week.isin([0, 1, 2])]["forecast_units"].mean()
    assert sat > other * 1.2


def test_backtest_reports_all_three_methods(panel):
    metrics, scored = fc.backtest(panel[panel["date"] < pd.Timestamp(RUN)], date(2026, 4, 1), date(2026, 4, 15))
    overall = metrics[metrics["level"] == "all"].set_index("method")
    assert set(overall.index) == {"baseline", "ml", "ml_weather"}
    assert overall["wape"].between(0, 2).all()
    assert (scored["run_date"] >= pd.Timestamp("2026-04-01")).all()