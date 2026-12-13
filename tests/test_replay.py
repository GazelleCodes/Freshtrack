"""Checks on the impact replay (step 10), on a small slice so they run fast."""
from datetime import date

import numpy as np
import pandas as pd
import pytest

from data_generator import config
from data_generator.calendar_nl import build_calendar
from data_generator.demand import build_demand
from data_generator.store_sim import HabitPolicy, Lot
from data_generator.weather import CACHE_FILE
from evaluation import replay

pytestmark = pytest.mark.skipif(not CACHE_FILE.exists(), reason="run data_generator.weather first")

STORES, PRODUCTS = ["ST01"], ["P19", "P28", "P33"]          # baguette, minced beef, sandwich (not donatable)
START, END = date(2026, 10, 1), date(2027, 1, 15)
GO_LIVE = date(2026, 12, 1)


class ConstantModel:
    """A stand-in for the ML model (keeps the test fast): last week's average, or 10 when unknown.

    It depends on the store's own sales history, so a forecast reused from another run would show."""
    feature_names_ = ["horizon", "mean_7d"]

    def predict(self, X):                                       # X columns follow feature_names_
        last_week = np.asarray(X, dtype=float)[:, 1]
        return np.where(np.isnan(last_week), 10.0, last_week)


@pytest.fixture(scope="module")
def setup():
    demand, _ = build_demand()
    calendar = build_calendar()
    panel = pd.DataFrame({"store_id": ["ST01"] * 3, "product_id": PRODUCTS,
                          "category": ["bakery", "meat_fish", "ready_meals"],
                          "store_code": [0] * 3, "product_code": [0, 1, 2], "category_code": [0, 1, 2]})
    forecaster = replay.Forecaster(ConstantModel(), panel, calendar)
    products = pd.read_csv(config.CONFIG_DIR / "products.csv")
    return demand, calendar, forecaster, products


def run(setup, name, seed=42, z=1.0):
    demand, calendar, forecaster, _ = setup
    return replay.simulate(replay.make_policy(name, forecaster, GO_LIVE, z), demand, calendar,
                           START, END, seed, store_ids=STORES, product_ids=PRODUCTS)


def test_scenarios_are_identical_before_go_live(setup):
    """Common random numbers: until go-live every scenario must produce exactly the same days."""
    a, b = run(setup, "old_habits"), run(setup, "freshtrack")
    before = lambda df: df[df["sale_date"] < GO_LIVE].reset_index(drop=True)          # noqa: E731
    pd.testing.assert_frame_equal(before(a["sales"]), before(b["sales"]))


def test_same_seed_same_result(setup):
    pd.testing.assert_frame_equal(run(setup, "freshtrack")["waste"], run(setup, "freshtrack")["waste"])


def test_donations_follow_the_rules(setup):
    waste = run(setup, "freshtrack")["waste"]
    donated = waste[waste["outcome"] == "donated"]
    assert len(donated) > 0
    assert "P33" not in set(donated["product_id"])                 # sandwiches may not be donated
    assert (donated["waste_date"] >= GO_LIVE).all()                # only once FreshTrack is live
    old = run(setup, "old_habits")["waste"]
    assert (old["outcome"] == "discarded").all()                   # old habits never donate


def test_units_add_up(setup):
    f = run(setup, "freshtrack")
    delivered = f["deliveries"]["qty_received"].sum()
    used = f["sales"]["units_sold"].sum() + f["waste"]["qty"].sum()
    assert 0 <= delivered - used < 0.1 * delivered


def test_forecast_orders_follow_the_forecast(setup):
    """With a flat forecast of 10 a day, an order covers about 10 x cover days, rounded up to cases."""
    _, _, forecaster, products = setup
    forecaster.reset()
    policy = replay.make_policy("forecast_orders", forecaster, GO_LIVE, z=0.0)
    store = pd.Series({"store_id": "ST01"})
    product = products.set_index("product_id").loc["P28"].copy()
    product["product_id"] = "P28"
    qty = policy.order_qty([30] * 7, stock_at_arrival=0, days_to_cover=2, case_size=6, shelf_life=5,
                           day=date(2026, 12, 7), delivery_day=date(2026, 12, 8), following=date(2026, 12, 10),
                           store=store, product=product, sales_by_date={}, plan=setup[0].query(
                               "store_id == 'ST01' and product_id == 'P28'").set_index("demand_date"))
    assert qty == 24                                               # 2 days x 10 = 20, rounded up to 4 cases of 6
    assert qty < HabitPolicy().order_qty([30] * 7, 0, 2, 6, 5)     # the habit would order on last week's 30 a day


def test_before_go_live_freshtrack_behaves_like_the_habit(setup):
    _, _, forecaster, _ = setup
    policy = replay.make_policy("freshtrack", forecaster, GO_LIVE, z=1.0)
    lot = Lot("L1", date(2026, 11, 1), date(2026, 11, 5), 20)
    assert policy.markdown(lot, date(2026, 11, 5)) == HabitPolicy().markdown(lot, date(2026, 11, 5))
    assert policy.donate(lot, date(2026, 11, 5), np.random.default_rng(1)) == 0


def test_measure_reports_the_headline_numbers(setup):
    m = replay.measure(run(setup, "freshtrack"), setup[3], GO_LIVE, END)
    for key in ["waste_rate_pct", "discarded_kg", "donated_kg", "discarded_co2e_kg", "lost_sales_pct", "gross_margin_eur"]:
        assert key in m and np.isfinite(m[key])
    assert m["donated_kg"] > 0


def test_runs_do_not_share_forecasts(setup):
    """A run must not reuse forecasts made from another run's sales history (regression test)."""
    run(setup, "freshtrack", seed=42)                       # fills the cache with one history
    after_other = run(setup, "freshtrack", seed=99)
    setup[2].reset()
    clean = run(setup, "freshtrack", seed=99)
    pd.testing.assert_frame_equal(after_other["deliveries"], clean["deliveries"])
def test_safety_margin_per_category(setup):
    """A {category: z} table: minced beef (meat_fish) gets its own margin, other categories theirs."""
    demand, _, forecaster, products = setup
    forecaster.reset()
    store = pd.Series({"store_id": "ST01"})
    product = products.set_index("product_id").loc["P28"].copy()        # minced beef, category meat_fish
    product["product_id"] = "P28"
    plan = demand.query("store_id == 'ST01' and product_id == 'P28'").set_index("demand_date")
    args = dict(recent_sales=[30] * 7, stock_at_arrival=0, days_to_cover=2, case_size=6, shelf_life=5,
                day=date(2026, 12, 7), delivery_day=date(2026, 12, 8), following=date(2026, 12, 10),
                store=store, product=product, sales_by_date={}, plan=plan)
    small = replay.make_policy("forecast_orders", forecaster, GO_LIVE, z={"meat_fish": 0.0, "bakery": 4.0})
    large = replay.make_policy("forecast_orders", forecaster, GO_LIVE, z={"meat_fish": 4.0, "bakery": 0.0})
    assert small.order_qty(**args) == 24                     # 2 days x 10, no margin, rounded up to cases of 6
    assert large.order_qty(**args) > 24                      # same product, bigger margin for its category


def test_choose_z_per_category():
    """Per category, the smallest z whose empty shelves are no worse than the old habits."""
    cal = pd.DataFrame({
        "category": ["bakery"] * 3 + ["dairy"] * 3,
        "z": [0.0, 1.0, 2.0] * 2,
        "lost_sales_pct": [2.0, 1.0, 0.5, 3.0, 2.0, 1.0],
        "old_habits_lost_sales_pct": [1.2] * 3 + [1.5] * 3,
    })
    assert replay.choose_z_per_category(cal) == {"bakery": 1.0, "dairy": 2.0}