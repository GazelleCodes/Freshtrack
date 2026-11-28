"""Checks on the store simulation, on a small slice so they run fast."""
from datetime import date

import pytest

from data_generator.calendar_nl import build_calendar
from data_generator.demand import build_demand
from data_generator.store_sim import HabitPolicy, run
from data_generator.weather import CACHE_FILE

pytestmark = pytest.mark.skipif(not CACHE_FILE.exists(), reason="run data_generator.weather first")

START, END = date(2025, 11, 1), date(2026, 1, 31)        # includes Christmas closing
PRODUCTS = ["P01", "P19", "P21", "P27"]                   # strawberries, baguette, milk, chicken


@pytest.fixture(scope="module")
def frames():
    demand, _ = build_demand()
    return run(demand, build_calendar(), START, END, store_ids=["ST01"], product_ids=PRODUCTS)


def test_units_add_up(frames):
    """Everything delivered is sold, wasted, or still on the shelf: never more."""
    delivered = frames["deliveries"]["qty_received"].sum()
    used = frames["sales"]["units_sold"].sum() + frames["waste"]["qty"].sum()
    assert 0 <= delivered - used < 0.1 * delivered


def test_nothing_on_the_shelf_past_its_date(frames):
    snap = frames["snapshots"]
    assert (snap["expiry_date"] >= snap["snapshot_date"]).all()
    assert (snap["qty_on_hand"] > 0).all()


def test_no_trading_when_closed(frames):
    assert date(2025, 12, 25) not in set(frames["sales"]["sale_date"])
    assert date(2025, 12, 25) not in set(frames["deliveries"]["delivery_date"])


def test_sales_never_exceed_demand_plus_markdown_buyers(frames):
    truth = frames["truth"]
    assert (truth["lost_sales"] >= 0).all()
    assert (truth["lost_sales"] <= truth["true_demand"]).all()


def test_rulebook_values(frames):
    assert frames["deliveries"]["lot_id"].is_unique
    assert set(frames["waste"]["reason"]) <= {"expired", "damaged", "quality"}
    assert set(frames["waste"]["outcome"]) <= {"discarded", "donated"}
    assert (frames["markdowns"]["discount_pct"].between(1, 99)).all()


def test_habit_rounds_up_to_full_cases():
    qty = HabitPolicy().order_qty([10] * 7, stock_at_arrival=0, days_to_cover=1,
                                  case_size=12, shelf_life=5)
    assert qty % 12 == 0 and qty >= 10 * 1.5 * 1.2