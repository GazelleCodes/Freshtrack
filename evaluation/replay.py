"""Step 10: does FreshTrack actually reduce waste? A replay of the same days, with and without it.

The store simulator (data_generator/store_sim.py) is run again from a warm-up date to the end of the
simulation, with exactly the same customer demand. Until go-live every scenario uses the old habits;
from go-live (1 Dec 2026) each scenario uses its own policy:

    old_habits        what the stores did before: last week's average x 1.2, rounded up; red sticker on the last day
    forecast_orders   FreshTrack's ML forecast decides the orders (plus a safety margin); no other changes
    alerts_only       old ordering habits, but stores act on the morning alerts: discount at-risk lots a day
                      earlier and offer donatable leftovers to the food bank
    freshtrack        forecast orders AND acting on the alerts

Fairness rules:
  * Same demand for every scenario: customers do not know which policy the store uses.
  * Common random numbers: every store x product has its own random stream, so scenarios differ only
    because of the policy, not because of luck. Each scenario is repeated with 3 seeds.
  * The ML model is trained ONCE on history before go-live and never sees the replay period.
  * The safety margin (z) is chosen PER CATEGORY on Sep-Nov 2026 with a model trained up to 1 Sep 2026,
    i.e. before and separately from the period that is reported, so the result is not tuned on itself.
"""
import math
import os
import warnings
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import date, timedelta

import numpy as np
import pandas as pd
import yaml
from threadpoolctl import threadpool_limits

from data_generator import config, store_sim
from data_generator.store_sim import (CUSTOMER_FIFO_SHARE, LAST_DAY_DISCOUNT, MARKDOWN_SELL_SHARE,
                                      HabitPolicy, Records)
from ft_pipeline import forecast as fc

IMPACT = yaml.safe_load((config.CONFIG_DIR / "impact.yml").read_text(encoding="utf-8"))
REPLAY = IMPACT["replay"]
SCENARIOS = ["old_habits", "forecast_orders", "alerts_only", "freshtrack"]
MAX_HORIZON = 7


# --------------------------------------------------------------------------------------
# The forecaster used inside the simulation (same model and features as ft_pipeline/forecast.py)
# --------------------------------------------------------------------------------------
class Forecaster:
    """Predicts units sold per day for one store x product, from what the store has seen so far.

    Features are computed exactly like forecast.make_features, but from the simulated store's own
    sales (a dict date -> units), so the replay never uses information the store would not have."""

    def __init__(self, model, panel: pd.DataFrame, calendar: pd.DataFrame):
        self.model = model
        self.codes = {col: dict(zip(panel[src], panel[col])) for col, src in
                      [("store_code", "store_id"), ("product_code", "product_id"), ("category_code", "category")]}
        self.holidays = set(calendar.loc[calendar["is_holiday"], "cal_date"])
        self.closed = set(calendar.loc[calendar["store_closed"], "cal_date"])
        self._plans, self._cache = {}, {}

    def reset(self):
        """Forget cached forecasts (call at the start of every simulation run)."""
        self._cache.clear()

    def _plan(self, sid, pid, plan: pd.DataFrame):
        key = (sid, pid)
        if key not in self._plans:
            self._plans[key] = (dict(zip(plan.index, plan["promo_flag"].astype(bool))),
                                dict(zip(plan.index, plan["discount_pct"].astype(float))))
        return self._plans[key]

    def features(self, sid, pid, category, sales: dict, plan: pd.DataFrame, run_date: date, horizons) -> pd.DataFrame:
        promo, discount = self._plan(sid, pid, plan)

        def units(d):                                  # open-day sales, NaN when closed or unknown
            if d in self.closed or d >= run_date:
                return np.nan
            v = sales.get(d)
            return np.nan if v is None else float(v)

        past = [units(run_date - timedelta(days=k)) for k in range(1, 29)]       # yesterday first
        last7 = [v for v in past[:7] if not np.isnan(v)]
        last28 = [v for v in past if not np.isnan(v)]
        rows = []
        for h in horizons:
            t = run_date + timedelta(days=h - 1)
            first = 1 if h <= 7 else 2
            same_wd = [units(t - timedelta(days=7 * k)) for k in range(first, first + 4)]
            same_wd = [v for v, k in zip(same_wd, range(first, first + 4))
                       if not np.isnan(v) and not promo.get(t - timedelta(days=7 * k), False)]
            ly = [units(t - timedelta(days=364 + d)) for d in (-3, 0, 3)]
            ly = [v for v in ly if not np.isnan(v)]
            xmas = date(t.year, 12, 25)
            rows.append({
                "horizon": h, "weekday": t.weekday(), "day_of_year": t.timetuple().tm_yday,
                "is_holiday": int(t in self.holidays), "days_to_christmas": max(-1, min(10, (xmas - t).days)),
                "is_dec_31": int(t.month == 12 and t.day == 31), "discount_pct": discount.get(t, 0.0),
                "same_weekday_4w": np.mean(same_wd) if same_wd else np.nan,
                "mean_7d": np.mean(last7) if last7 else np.nan,
                "mean_28d": np.mean(last28) if len(last28) >= 7 else np.nan,
                "zero_share_28d": np.mean([v == 0 for v in last28]) if len(last28) >= 7 else np.nan,
                "last_year_same_week": np.mean(ly) if ly else np.nan,
                "store_code": self.codes["store_code"][sid], "product_code": self.codes["product_code"][pid],
                "category_code": self.codes["category_code"][category],
            })
        return pd.DataFrame(rows)

    def predict(self, sid, pid, category, sales, plan, run_date: date) -> dict:
        """Forecast for horizons 1..7 from run_date (cached: the evening order reuses next morning's run)."""
        key = (sid, pid, run_date)
        if key not in self._cache:
            X = self.features(sid, pid, category, sales, plan, run_date, range(1, MAX_HORIZON + 1))
            A = X[self.model.feature_names_].to_numpy(dtype=float)       # plain array: much faster than a table
            with threadpool_limits(limits=1), warnings.catch_warnings():  # 7 rows: threads cost more than they save
                warnings.simplefilter("ignore", UserWarning)              # "X has no feature names": same columns, same order
                pred = np.clip(self.model.predict(A), 0, None)
            self._cache[key] = {run_date + timedelta(days=h - 1): (0.0 if (run_date + timedelta(days=h - 1)) in self.closed
                                                                    else float(p))
                                for h, p in zip(range(1, MAX_HORIZON + 1), pred)}
        return self._cache[key]


# --------------------------------------------------------------------------------------
# FreshTrack as a store policy
# --------------------------------------------------------------------------------------
@dataclass
class FreshTrackPolicy:
    forecaster: Forecaster
    go_live: date = config.GO_LIVE
    forecast_orders: bool = True        # order with the ML forecast
    act_on_alerts: bool = True          # earlier discounts + food-bank donations
    z: float | dict = 1.0               # safety stock: one number for all, or {category: z}
    dispersion: float = 2.0             # demand variance = dispersion x mean (demand is more variable than Poisson)
    markdown_pct: int = REPLAY["markdown_pct"]
    foodbank_share: float = REPLAY["foodbank_collect_share"]
    habit: HabitPolicy = field(default_factory=HabitPolicy)
    _surplus: dict = field(default_factory=dict, repr=False)

    def z_for(self, category: str) -> float:
        """The safety margin for one category (a single number applies to every category)."""
        if isinstance(self.z, dict):
            return float(self.z.get(category, max(self.z.values())))     # unknown category: the safest margin
        return float(self.z)

    def _forecast(self, ctx, run_date):
        p = ctx["product"]
        return self.forecaster.predict(ctx["store"]["store_id"], p["product_id"], p["category"],
                                       ctx["sales_by_date"], ctx["plan"], run_date)

    def order_qty(self, recent_sales, stock_at_arrival, days_to_cover, case_size, shelf_life, **ctx) -> int:
        day = ctx.get("day")
        if not self.forecast_orders or day is None or day < self.go_live - timedelta(days=1):
            return self.habit.order_qty(recent_sales, stock_at_arrival, days_to_cover, case_size, shelf_life)
        delivery, following = ctx["delivery_day"], ctx["following"]
        fcast = self._forecast(ctx, day + timedelta(days=1))          # tonight we know today's sales
        last_day = min(following, delivery + timedelta(days=shelf_life))
        cover = [delivery + timedelta(days=i) for i in range((last_day - delivery).days)]
        mu = sum(fcast.get(d, 0.0) for d in cover)
        target = mu + self.z_for(ctx["product"]["category"]) * math.sqrt(self.dispersion * mu)
        need = max(0.0, target - stock_at_arrival)
        return int(math.ceil(need / case_size)) * case_size          # suppliers still deliver full cases

    def markdown(self, lot, today, **ctx):
        if not self.act_on_alerts or today < self.go_live:
            return self.habit.markdown(lot, today)
        days_left = (lot.expiry - today).days
        if days_left <= 1 and lot.qty:
            fcast = self._forecast(ctx, today)
            demand = sum(v for d, v in fcast.items() if d <= lot.expiry)
            older = sum(l.qty for l in ctx["lots"] if l.expiry < lot.expiry)
            expected = max(0.0, CUSTOMER_FIFO_SHARE * demand - older)
            surplus = lot.qty - expected
            if surplus >= 3 and surplus >= 0.10 * lot.qty:               # the same MEDIUM threshold as Gold
                self._surplus[lot.lot_id] = surplus
                return self.markdown_pct
        return self.habit.markdown(lot, today)

    def markdown_buyers(self, lot, pct, rng, **ctx) -> int:
        """Extra bargain hunters for a discounted lot.

        The simulator's own rule (used for the old habit's last-day sticker) lets a discount sell a share
        of the WHOLE lot to extra customers. For FreshTrack's early discount that would be too generous:
        extra buyers are limited to the surplus the store expected not to sell (conservative)."""
        share = min(1.0, MARKDOWN_SELL_SHARE * pct / LAST_DAY_DISCOUNT)
        surplus = self._surplus.pop(lot.lot_id, None)
        eligible = lot.qty if surplus is None else min(lot.qty, int(round(surplus)))
        return int(rng.binomial(eligible, share))

    def donate(self, lot, today, rng, **ctx) -> int:
        """Leftovers on their last day: offered to the food bank if the product may be donated.
        Use-by (TGT) food is collected before closing on the expiry day, never after."""
        if not self.act_on_alerts or today < self.go_live or lot.expiry != today:
            return 0
        if str(ctx["product"]["donatable"]).lower() != "true":
            return 0
        return int(rng.binomial(lot.qty, self.foodbank_share))


# --------------------------------------------------------------------------------------
# Running the scenarios
# --------------------------------------------------------------------------------------
def train_model(sales_history: pd.DataFrame, calendar, promotions, products, weather, before: date):
    """The same model as the live pipeline, trained only on sales before `before`."""
    hist = sales_history[pd.to_datetime(sales_history["sale_date"]) < pd.Timestamp(before)]
    panel = fc.build_panel(hist, calendar, promotions, products, weather)
    feats = fc.make_features(panel[panel["date"] < pd.Timestamp(before)])
    return fc.train(feats, use_weather=False), panel


def make_policy(name: str, forecaster: Forecaster, go_live: date, z):
    if name == "old_habits":
        return HabitPolicy()
    return FreshTrackPolicy(forecaster, go_live=go_live, z=z,
                            forecast_orders=name in ("forecast_orders", "freshtrack"),
                            act_on_alerts=name in ("alerts_only", "freshtrack"))


def simulate(policy, demand, calendar, start: date, end: date, seed: int,
             store_ids=None, product_ids=None) -> dict:
    """Like store_sim.run, but every store x product gets its own random stream (common random numbers)."""
    products = pd.read_csv(config.CONFIG_DIR / "products.csv")
    stores = pd.read_csv(config.CONFIG_DIR / "stores.csv")
    if store_ids:
        stores = stores[stores["store_id"].isin(store_ids)]
    if product_ids:
        products = products[products["product_id"].isin(product_ids)]
    closed = set(calendar.loc[calendar["store_closed"], "cal_date"])
    groups = dict(tuple(demand.groupby(["store_id", "product_id"])))
    if hasattr(policy, "forecaster"):
        policy.forecaster.reset()          # forecasts depend on this run's own sales: never reuse another run's
    rec = Records()
    for _, store in stores.iterrows():
        for _, product in products.iterrows():
            rng = np.random.default_rng([seed, int(store["store_id"][2:]), int(product["product_id"][1:])])
            store_sim.simulate_series(store, product, groups[(store["store_id"], product["product_id"])],
                                      closed, start, end, policy, rng, rec)
    return rec.to_frames()


def measure(frames: dict, products: pd.DataFrame, start: date, end: date) -> dict:
    """Headline numbers for one run, only for days from start to end."""
    def window(df, col):
        return df[(df[col] >= start) & (df[col] <= end)]
    p = products.set_index("product_id")
    co2 = {pid: IMPACT["co2"]["food_types"][t] for pid, t in IMPACT["co2"]["products"].items()}
    dl, sl = window(frames["deliveries"], "delivery_date"), window(frames["sales"], "sale_date")
    ws, tr = window(frames["waste"], "waste_date"), window(frames["truth"], "truth_date")
    md = window(frames["markdowns"], "markdown_date")
    disc, don = ws[ws["outcome"] == "discarded"], ws[ws["outcome"] == "donated"]

    def kg(df, col="qty"):
        return float((df[col] * df["product_id"].map(p["weight_kg"])).sum())

    def eur(df, col="qty"):
        return float((df[col] * df["product_id"].map(p["unit_cost_eur"])).sum())

    def co2e(df, col="qty"):
        return float((df[col] * df["product_id"].map(p["weight_kg"]) * df["product_id"].map(co2)).sum())

    delivered = int(dl["qty_received"].sum())
    revenue = float(sl["revenue_eur"].sum())
    cogs = eur(dl, "qty_received")
    return {
        "units_delivered": delivered,
        "units_sold": int(sl["units_sold"].sum()),
        "units_discarded": int(disc["qty"].sum()),
        "units_donated": int(don["qty"].sum()),
        "waste_rate_pct": 100 * disc["qty"].sum() / max(delivered, 1),
        "discarded_kg": kg(disc), "donated_kg": kg(don),
        "discarded_cost_eur": eur(disc), "donated_cost_eur": eur(don),
        "discarded_co2e_kg": co2e(disc), "donated_co2e_kg": co2e(don),
        "lost_sales_pct": 100 * tr["lost_sales"].sum() / max(tr["true_demand"].sum(), 1),
        "revenue_eur": revenue, "cost_of_goods_eur": cogs, "gross_margin_eur": revenue - cogs,
        "markdown_lots": int(len(md)),
    }


def by_category(frames: dict, products: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """Per category, for days from start to end: discarded kg, waste rate and lost sales (empty shelves)."""
    p = products.set_index("product_id")

    def window(df, col):
        d = df[(df[col] >= start) & (df[col] <= end)]
        return d.assign(category=d["product_id"].map(p["category"]))

    dl = window(frames["deliveries"], "delivery_date")
    ws = window(frames["waste"], "waste_date")
    tr = window(frames["truth"], "truth_date")
    disc = ws[ws["outcome"] == "discarded"]
    out = pd.DataFrame({
        "units_delivered": dl.groupby("category")["qty_received"].sum(),
        "units_discarded": disc.groupby("category")["qty"].sum(),
        "discarded_kg": (disc["qty"] * disc["product_id"].map(p["weight_kg"])).groupby(disc["category"]).sum(),
        "true_demand": tr.groupby("category")["true_demand"].sum(),
        "lost_sales": tr.groupby("category")["lost_sales"].sum(),
    }).fillna(0)
    out["waste_rate_pct"] = 100 * out["units_discarded"] / out["units_delivered"].clip(lower=1)
    out["lost_sales_pct"] = 100 * out["lost_sales"] / out["true_demand"].clip(lower=1)
    out.index.name = "category"
    return out.reset_index()


def choose_z(table: pd.DataFrame, old_lost_sales_pct: float) -> float:
    """One margin for everything: the smallest z whose lost sales are no worse than the old habits."""
    ok = table[table["lost_sales_pct"] <= old_lost_sales_pct]
    if ok.empty:
        raise RuntimeError("No safety margin in service_z_grid keeps lost sales at the old-habits level; "
                           "add larger values to config/impact.yml")
    return float(ok["z"].min())


def choose_z_per_category(cal_cat: pd.DataFrame) -> dict:
    """Per category: the smallest z whose lost sales in that category are no worse than the old habits.

    cal_cat has one row per category x z with lost_sales_pct and old_habits_lost_sales_pct (calibration
    period). If no z is good enough for a category, its largest z is used (the safest choice)."""
    chosen = {}
    for category, g in cal_cat.groupby("category"):
        ok = g[g["lost_sales_pct"] <= g["old_habits_lost_sales_pct"] + 1e-9]
        chosen[category] = float(ok["z"].min()) if not ok.empty else float(g["z"].max())
    return chosen


# --------------------------------------------------------------------------------------
# Running many scenarios at once (one per CPU core)
# --------------------------------------------------------------------------------------
_WORKER = {}


def _init_worker(model, panel, go_live):
    from data_generator.calendar_nl import build_calendar
    from data_generator.demand import build_demand
    demand, _ = build_demand()
    calendar = build_calendar()
    _WORKER.update(demand=demand, calendar=calendar, go_live=go_live,
                   forecaster=Forecaster(model, panel, calendar),
                   products=pd.read_csv(config.CONFIG_DIR / "products.csv"))


def _run_one(job):
    name, seed, start, end, z = job
    w = _WORKER
    frames = simulate(make_policy(name, w["forecaster"], w["go_live"], z), w["demand"], w["calendar"],
                      start, end, seed)
    return (name, seed, measure(frames, w["products"], w["go_live"], end),
            by_category(frames, w["products"], w["go_live"], end))


def run_parallel(jobs, model, panel, go_live, workers=None):
    """Run (scenario, seed, start, end, z) jobs in parallel processes. Results come back in job order."""
    workers = workers or max(1, min(len(jobs), (os.cpu_count() or 2) - 1))
    with ProcessPoolExecutor(max_workers=workers, initializer=_init_worker,
                             initargs=(model, panel, go_live)) as pool:
        yield from pool.map(_run_one, jobs)