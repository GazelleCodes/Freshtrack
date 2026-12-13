"""Demand forecast for FreshTrack: a machine-learning model compared with the simple baseline.

Plain pandas + scikit-learn, so it is tested with pytest on Windows, and the very same file
runs on Databricks (scripts/deploy_databricks.py copies it next to the forecast notebook).

Forecast question: on the morning of `run_date` (sales known up to yesterday), how many units of
each product will each store sell on each of the next 14 days (horizon 1 = today)?

Three methods are compared on months the models never saw:
    baseline      same weekday, last 4 weeks, x promotion uplift   (what Gold used until now)
    ml            gradient-boosted trees on sales history, calendar, promotions
    ml_weather    the same, plus weather for the next 3 days only (a realistic forecast range)
"""
from datetime import date

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

HORIZONS = range(1, 15)
WEATHER_DAYS = 3                 # weather is only trusted for today + 2 days
CATEGORICAL = ["store_code", "product_code", "category_code"]
BASE_FEATURES = ["horizon", "weekday", "day_of_year", "is_holiday", "days_to_christmas", "is_dec_31",
                 "discount_pct", "same_weekday_4w", "mean_7d", "mean_28d", "zero_share_28d",
                 "last_year_same_week", *CATEGORICAL]
WEATHER_FEATURES = ["temp_dev", "precipitation_mm"]


# --------------------------------------------------------------------------------------
# 1. A complete daily table: one row per date x store x product
# --------------------------------------------------------------------------------------
def build_panel(sales, calendar, promotions, products, weather) -> pd.DataFrame:
    """Daily units per store x product, with calendar, promotion and weather columns.

    Closed days get units = 0 and closed = True (they are never used for training or scoring)."""
    sales = sales.assign(sale_date=pd.to_datetime(sales["sale_date"]))
    cal = calendar.assign(cal_date=pd.to_datetime(calendar["cal_date"]))
    dates = cal.loc[(cal["cal_date"] >= sales["sale_date"].min()), "cal_date"]
    stores, prods = sorted(sales["store_id"].unique()), sorted(products["product_id"])
    idx = pd.MultiIndex.from_product([stores, prods, dates], names=["store_id", "product_id", "date"])
    p = pd.DataFrame(index=idx).reset_index()

    p = p.merge(sales.rename(columns={"sale_date": "date"})[["date", "store_id", "product_id", "units_sold", "promo_flag"]],
                on=["date", "store_id", "product_id"], how="left")
    p = p.merge(cal.rename(columns={"cal_date": "date"})[["date", "is_holiday", "store_closed"]], on="date", how="left")
    p["closed"] = p["store_closed"].fillna(False).astype(bool)
    p["is_holiday"] = p["is_holiday"].fillna(False).astype(int)
    p["units"] = p["units_sold"].astype(float)
    p.loc[p["closed"], "units"] = 0.0
    p["promo_flag"] = p["promo_flag"].fillna(False).astype(bool)

    # Promotions are known in advance (they are planned), so they can be used for future days.
    promo = promotions.assign(start_date=pd.to_datetime(promotions["start_date"]),
                              end_date=pd.to_datetime(promotions["end_date"]))
    p["discount_pct"] = 0.0
    for r in promo.itertuples():
        m = (p["product_id"] == r.product_id) & p["date"].between(r.start_date, r.end_date)
        if r.store_id != "ALL":
            m &= p["store_id"] == r.store_id
        p.loc[m, "discount_pct"] = float(r.discount_pct)

    w = weather.assign(date=pd.to_datetime(weather["weather_date"]))
    w["temp_normal"] = w.groupby(["store_id", w["date"].dt.month])["temp_max_c"].transform("mean")
    w["temp_dev"] = w["temp_max_c"] - w["temp_normal"]
    p = p.merge(w[["date", "store_id", "temp_dev", "precipitation_mm"]], on=["date", "store_id"], how="left")

    cats = products.set_index("product_id")["category"]
    p["category"] = p["product_id"].map(cats)
    for col, src in [("store_code", "store_id"), ("product_code", "product_id"), ("category_code", "category")]:
        p[col] = p[src].astype("category").cat.codes
    p["weekday"] = p["date"].dt.day_of_week
    p["day_of_year"] = p["date"].dt.day_of_year
    xmas = pd.to_datetime(p["date"].dt.year.astype(str) + "-12-25")
    p["days_to_christmas"] = (xmas - p["date"]).dt.days.clip(-1, 10)
    p["is_dec_31"] = ((p["date"].dt.month == 12) & (p["date"].dt.day == 31)).astype(int)
    return p.sort_values(["store_id", "product_id", "date"]).reset_index(drop=True)


# --------------------------------------------------------------------------------------
# 2. Features: only what is known on the morning of run_date
# --------------------------------------------------------------------------------------
def make_features(panel: pd.DataFrame, horizons=HORIZONS) -> pd.DataFrame:
    """One row per target date x store x product x horizon.

    For horizon h the target date is run_date + (h - 1) and the newest sales we may use are
    from run_date - 1, i.e. h days before the target. Every history feature is shifted by h."""
    open_units = panel["units"].where(~panel["closed"])
    normal_units = open_units.where(~panel["promo_flag"])            # baseline ignores promotion days
    roll7 = open_units.groupby([panel["store_id"], panel["product_id"]]).transform(lambda s: s.rolling(7, 1).mean())
    roll28 = open_units.groupby([panel["store_id"], panel["product_id"]]).transform(lambda s: s.rolling(28, 7).mean())
    zero28 = (open_units == 0).astype(float).where(open_units.notna()).groupby(
        [panel["store_id"], panel["product_id"]]).transform(lambda s: s.rolling(28, 7).mean())

    def lag(series, k):
        return series.groupby([panel["store_id"], panel["product_id"]]).shift(k)

    frames = []
    for h in horizons:
        f = panel.copy()
        f["horizon"] = h
        f["run_date"] = f["date"] - pd.Timedelta(days=h - 1)
        # Same weekday in the 4 weeks before run_date: lags 7..28 for h<=7, 14..35 for h>=8
        first = 1 if h <= 7 else 2
        f["same_weekday_4w"] = pd.concat([lag(normal_units, 7 * k) for k in range(first, first + 4)], axis=1).mean(axis=1)
        f["mean_7d"] = lag(roll7, h)
        f["mean_28d"] = lag(roll28, h)
        f["zero_share_28d"] = lag(zero28, h)
        f["last_year_same_week"] = pd.concat([lag(open_units, 364 + d) for d in (-3, 0, 3)], axis=1).mean(axis=1)
        if h > WEATHER_DAYS:                                          # no trustworthy weather that far ahead
            f[["temp_dev", "precipitation_mm"]] = np.nan
        frames.append(f)
    out = pd.concat(frames, ignore_index=True)
    return out[out["same_weekday_4w"].notna() | out["mean_28d"].notna()]


# --------------------------------------------------------------------------------------
# 3. The three methods
# --------------------------------------------------------------------------------------
def promo_uplift(panel: pd.DataFrame, before: pd.Timestamp) -> pd.Series:
    """Per product: average sales on promotion days / normal days, between 1x and 2x (as in Gold)."""
    hist = panel[(panel["date"] < before) & ~panel["closed"]]
    m = hist.groupby(["product_id", "promo_flag"])["units"].mean().unstack()
    ratio = (m.get(True) / m.get(False)) if True in m.columns else pd.Series(1.0, index=m.index)
    return ratio.fillna(1.0).clip(1.0, 2.0)


def baseline_predict(rows: pd.DataFrame, uplift: pd.Series) -> np.ndarray:
    base = rows["same_weekday_4w"].fillna(rows["mean_28d"]).fillna(0.0)
    factor = np.where(rows["discount_pct"] > 0, rows["product_id"].map(uplift).fillna(1.0), 1.0)
    return np.where(rows["closed"], 0.0, base * factor)


def train(rows: pd.DataFrame, use_weather: bool, seed: int = 42) -> HistGradientBoostingRegressor:
    rows = rows[~rows["closed"] & rows["units"].notna()]
    feats = [c for c in BASE_FEATURES + (WEATHER_FEATURES if use_weather else [])
             if rows[c].notna().any()]                     # e.g. no "last year" yet in a short history
    model = HistGradientBoostingRegressor(loss="poisson", learning_rate=0.08, max_iter=300, max_leaf_nodes=31,
                                         min_samples_leaf=40, l2_regularization=1.0,
                                         categorical_features=[feats.index(c) for c in CATEGORICAL],
                                         random_state=seed)
    model.fit(rows[feats], rows["units"])
    model.feature_names_ = feats
    return model


def ml_predict(model, rows: pd.DataFrame) -> np.ndarray:
    pred = model.predict(rows[model.feature_names_])
    return np.where(rows["closed"], 0.0, np.clip(pred, 0, None))


# --------------------------------------------------------------------------------------
# 4. Fair test on months the models never saw
# --------------------------------------------------------------------------------------
def wape(y, p) -> float:
    return float(np.abs(y - p).sum() / max(y.sum(), 1e-9))


def bias(y, p) -> float:
    return float((p - y).sum() / max(y.sum(), 1e-9))


def backtest(panel: pd.DataFrame, test_start: date, test_end: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Train on everything before test_start, score run_dates from test_start to test_end.

    Returns (metrics, scored_rows). Metrics: WAPE (lower is better) and bias, overall and per
    category and horizon group."""
    feats = make_features(panel)
    start, end = pd.Timestamp(test_start), pd.Timestamp(test_end)
    # Training rows: the target date AND its run_date are before the test period (no peeking)
    train_rows = feats[feats["date"] < start]
    test = feats[(feats["run_date"] >= start) & (feats["run_date"] <= end)
                 & ~feats["closed"] & feats["units"].notna()].copy()

    test["baseline"] = baseline_predict(test, promo_uplift(panel, start))
    test["ml"] = ml_predict(train(train_rows, use_weather=False), test)
    test["ml_weather"] = ml_predict(train(train_rows, use_weather=True), test)
    test["horizon_group"] = pd.cut(test["horizon"], [0, 3, 7, 14], labels=["days 1-3", "days 4-7", "days 8-14"]).astype(str)

    rows = []
    for level, groups in [("all", [("all", test)]),
                          ("category", list(test.groupby("category"))),
                          ("horizon", list(test.groupby("horizon_group")))]:
        for name, g in groups:
            for method in ["baseline", "ml", "ml_weather"]:
                rows.append({"level": level, "group": name, "method": method, "rows": len(g),
                             "actual_units": float(g["units"].sum()),
                             "wape": round(wape(g["units"], g[method]), 4),
                             "bias": round(bias(g["units"], g[method]), 4)})
    return pd.DataFrame(rows), test


# --------------------------------------------------------------------------------------
# 5. Daily forecast for one run_date (what Gold uses)
# --------------------------------------------------------------------------------------
def forecast(panel: pd.DataFrame, run_date: date, use_weather: bool = False):
    """Train on all history before run_date and forecast the next 14 days. Returns (rows, model)."""
    rd = pd.Timestamp(run_date)
    last = rd + pd.Timedelta(days=max(HORIZONS) - 1)
    if panel["date"].max() < last:
        raise ValueError(f"the calendar must reach {last.date()} to forecast 14 days ahead")
    hist = panel.copy()
    hist.loc[hist["date"] >= rd, ["units", "units_sold"]] = np.nan     # nothing from run_date onward is known
    hist.loc[hist["date"] >= rd, "promo_flag"] = False
    feats = make_features(hist)
    model = train(feats[feats["date"] < rd], use_weather)
    todo = feats[feats["run_date"] == rd].copy()
    todo["forecast_units"] = ml_predict(model, todo).round(2)
    out = todo.assign(run_date=rd.date(), target_date=todo["date"].dt.date)[
        ["run_date", "store_id", "product_id", "target_date", "horizon", "forecast_units"]]
    out["method"] = "ml_hgb_weather" if use_weather else "ml_hgb"
    return out.reset_index(drop=True), model