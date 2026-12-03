"""The store simulation: what happens on the shop floor, day by day.

For every store x product, each open day:
  1. Morning   - deliveries arrive as new batches (lots), each with its own expiry date.
  2. 06:00     - stock count: every lot on the shelf goes into `inventory_snapshot`.
  3. Markdowns - lots that expire today get a red sticker (old habit: last day only).
  4. Selling   - customers buy; most take the oldest pack, some the freshest.
                 When the shelf is empty, the remaining customers leave: lost sales.
  5. Closing   - damaged or spoiled stock, and expired lots, are thrown away (`waste_log`).
  6. Ordering  - the manager orders for the next delivery ("old habits": last
                 week's average sales, plus a margin, rounded UP to full cases).

The ordering, markdown and donation rules live in a Policy, so the same simulator can
replay the same days with FreshTrack's recommendations instead of the old habits
(see evaluation/replay.py). Policies get a `ctx` with what a manager would know that day.
"""
from dataclasses import dataclass, field
from datetime import date, timedelta

import numpy as np
import pandas as pd

from data_generator import config


# ----------------------------------------------------------------------------
# Settings for the shop floor
# ----------------------------------------------------------------------------
CUSTOMER_FIFO_SHARE = 0.8      # share of shoppers who take the oldest pack
DAMAGE_RATE = 0.001            # share of stock damaged per day (dropped, crushed)
QUALITY_LOSS_RATE = {          # share of stock per day that goes bad before its date
    "fruit": 0.008, "vegetables": 0.008,          # bruised, mouldy, wilted
}
ARRIVAL_LIFE_RANGE = (0.6, 1.0)  # lots arrive with 60-100% of their shelf life left
LAST_DAY_DISCOUNT = 35         # old habit: red sticker on the expiry day, % off
MARKDOWN_SELL_SHARE = 0.35     # share of red-sticker stock bargain hunters buy

# Delivery days per category (Monday = 0). Fresh bread comes every day; chilled
# products only a few times a week, so each order must last longer.
DELIVERY_WEEKDAYS = {
    "bakery": {0, 1, 2, 3, 4, 5, 6},
    "fruit": {0, 1, 2, 3, 4, 5},
    "vegetables": {0, 1, 2, 3, 4, 5},
    "dairy": {0, 2, 4},
    "meat_fish": {0, 2, 4},
    "ready_meals": {0, 2, 4},
}
DELIVERY_WEEKDAYS_BY_PRODUCT = {
    "P33": {0, 1, 2, 3, 4, 5, 6},                 # sandwiches (2-day life): every day
}


@dataclass
class Lot:
    lot_id: str
    received: date
    expiry: date
    qty: int


@dataclass
class HabitPolicy:
    """How stores ordered before FreshTrack."""
    margin: float = 1.2         # order 20% more than expected "to be safe"
    buffer_days: float = 0.5    # plus half a day extra
    lookback: int = 7           # based on the last week's sales

    def order_qty(self, recent_sales: list, stock_at_arrival: float,
                  days_to_cover: int, case_size: int, shelf_life: int, **ctx) -> int:
        """Order enough to last until the delivery after this one (never more days than the product keeps)."""
        recent = recent_sales[-self.lookback:]
        avg = sum(recent) / max(len(recent), 1)
        cover = min(days_to_cover + self.buffer_days, shelf_life)
        target = avg * cover * self.margin
        need = max(0.0, target - stock_at_arrival)
        cases = int(np.ceil(need / case_size))          # always round UP to full cases
        return cases * case_size

    def markdown(self, lot: Lot, today: date, **ctx):
        """Return a discount % for this lot today, or None."""
        return LAST_DAY_DISCOUNT if lot.expiry == today else None


@dataclass
class Records:
    """Everything the simulated store writes down (the export tables)."""
    sales: list = field(default_factory=list)
    snapshots: list = field(default_factory=list)
    deliveries: list = field(default_factory=list)
    waste: list = field(default_factory=list)
    markdowns: list = field(default_factory=list)
    truth: list = field(default_factory=list)          # lost sales: evaluation only

    def to_frames(self) -> dict:
        return {name: pd.DataFrame(rows) for name, rows in self.__dict__.items()}


def _next_open_day(d: date, closed: set) -> date:
    d += timedelta(days=1)
    while d in closed:
        d += timedelta(days=1)
    return d


def _next_delivery_day(d: date, closed: set, weekdays: set) -> date:
    """First open day after d on which this category is delivered."""
    d += timedelta(days=1)
    while d in closed or d.weekday() not in weekdays:
        d += timedelta(days=1)
    return d


def _take(lots: list, wanted: int) -> list:
    """Remove up to `wanted` units from lots in the given order. Returns [(lot, units)]."""
    taken = []
    for lot in lots:
        if wanted == 0:
            break
        n = min(lot.qty, wanted)
        if n:
            lot.qty -= n
            wanted -= n
            taken.append((lot, n))
    return taken


def simulate_series(store: pd.Series, product: pd.Series, demand: pd.DataFrame,
                    closed: set, start: date, end: date, policy, rng, rec: Records) -> None:
    """Simulate one store x product from `start` to `end`, appending to `rec`."""
    sid, pid = store["store_id"], product["product_id"]
    shelf_life = int(product["shelf_life_days"])
    case = int(product["case_size"])
    price = float(product["unit_price_eur"])
    date_type = product["date_type"]
    weekdays = DELIVERY_WEEKDAYS_BY_PRODUCT.get(pid, DELIVERY_WEEKDAYS[product["category"]])
    quality_rate = QUALITY_LOSS_RATE.get(product["category"], 0.0)
    demand_by_day = demand.set_index("demand_date")

    lots: list[Lot] = []
    recent_sales: list[int] = []
    sales_by_date: dict = {}                           # what the manager knows: units sold per day
    donate = getattr(policy, "donate", None)           # old habits: no donations
    pending = {}                                       # delivery date -> qty ordered

    # Opening stock: two days of typical demand, delivered on the first open day
    first_qty = int(np.ceil(product["base_daily_demand"] * store["size_factor"] * 2 / case) * case)
    first_open = start if start not in closed else _next_open_day(start, closed)
    pending[first_open] = first_qty

    d = start
    while d <= end:
        if d in closed:                                # shop closed: nothing happens
            d += timedelta(days=1)
            continue

        # 1. Morning deliveries -> new lots
        qty_in = pending.pop(d, 0)
        if qty_in:
            life = max(1, round(shelf_life * rng.uniform(*ARRIVAL_LIFE_RANGE)))
            lot = Lot(f"{sid}-{pid}-{d:%Y%m%d}", d, d + timedelta(days=life), qty_in)
            lots.append(lot)
            rec.deliveries.append({"delivery_date": d, "store_id": sid, "product_id": pid,
                                   "lot_id": lot.lot_id, "qty_received": qty_in,
                                   "date_type": date_type, "expiry_date": lot.expiry})

        # Lots that expired while the shop was closed (e.g. Christmas Day) are thrown away first
        for lot in lots:
            if lot.expiry < d:
                rec.waste.append({"waste_date": d, "store_id": sid, "product_id": pid,
                                  "lot_id": lot.lot_id, "qty": lot.qty,
                                  "outcome": "discarded", "reason": "expired"})
        lots = [l for l in lots if l.expiry >= d]

        # 2. 06:00 stock count
        for lot in lots:
            rec.snapshots.append({"snapshot_date": d, "store_id": sid, "product_id": pid,
                                  "lot_id": lot.lot_id, "received_date": lot.received,
                                  "date_type": date_type, "expiry_date": lot.expiry,
                                  "expiry_estimated": date_type == "NONE",
                                  "qty_on_hand": lot.qty})

        row = demand_by_day.loc[d]
        ctx = {"day": d, "store": store, "product": product, "sales_by_date": sales_by_date,
               "plan": demand_by_day, "closed": closed, "lots": lots}
        wanted = int(row["true_demand"])
        unit_price = price * (1 - row["discount_pct"] / 100)
        revenue, sold = 0.0, 0

        # 3. Markdowns: discounted lots attract bargain hunters on top of normal demand
        for lot in lots:
            pct = policy.markdown(lot, d, **ctx)
            if pct and lot.qty:
                buyers = getattr(policy, "markdown_buyers", None)
                extra = (buyers(lot, pct, rng, **ctx) if buyers
                         else int(rng.binomial(lot.qty, MARKDOWN_SELL_SHARE * pct / LAST_DAY_DISCOUNT)))
                rec.markdowns.append({"markdown_date": d, "store_id": sid, "product_id": pid,
                                      "lot_id": lot.lot_id, "discount_pct": pct,
                                      "units_marked": lot.qty})
                lot.qty -= extra
                sold += extra
                revenue += extra * price * (1 - pct / 100)

        # 4. Selling: oldest-first shoppers, then freshest-first shoppers
        oldest_first = sorted(lots, key=lambda l: l.expiry)
        fifo_customers = int(rng.binomial(wanted, CUSTOMER_FIFO_SHARE))
        got = _take(oldest_first, fifo_customers)
        got += _take(list(reversed(oldest_first)), wanted - fifo_customers)
        got_units = sum(n for _, n in got)
        missing = wanted - got_units                    # shelf ran out
        got += _take(oldest_first, missing)             # rest take whatever is left
        regular = sum(n for _, n in got)
        sold += regular
        revenue += regular * unit_price
        lost = wanted - regular

        rec.sales.append({"sale_date": d, "store_id": sid, "product_id": pid,
                          "units_sold": sold, "revenue_eur": round(revenue, 2),
                          "avg_price_eur": round(revenue / sold, 2) if sold else 0.0,
                          "promo_flag": bool(row["promo_flag"])})
        rec.truth.append({"truth_date": d, "store_id": sid, "product_id": pid,
                          "true_demand": wanted, "lost_sales": lost})
        recent_sales.append(sold)
        sales_by_date[d] = sold

        # 5. Closing: damage, quality loss, and expired lots go to waste
        for lot in lots:
            for reason, rate in (("damaged", DAMAGE_RATE), ("quality", quality_rate)):
                bad = int(rng.binomial(lot.qty, rate)) if lot.qty and rate else 0
                if bad:
                    lot.qty -= bad
                    rec.waste.append({"waste_date": d, "store_id": sid, "product_id": pid,
                                      "lot_id": lot.lot_id, "qty": bad,
                                      "outcome": "discarded", "reason": reason})
            if lot.expiry <= d and lot.qty:
                given = donate(lot, d, rng, **ctx) if donate else 0   # collected before closing
                if given:
                    rec.waste.append({"waste_date": d, "store_id": sid, "product_id": pid,
                                      "lot_id": lot.lot_id, "qty": given,
                                      "outcome": "donated", "reason": "expired"})
                    lot.qty -= given
                if lot.qty:
                    rec.waste.append({"waste_date": d, "store_id": sid, "product_id": pid,
                                      "lot_id": lot.lot_id, "qty": lot.qty,
                                      "outcome": "discarded", "reason": "expired"})
                lot.qty = 0
        lots = [l for l in lots if l.qty > 0 and l.expiry > d]

        # 6. Order the day before a delivery day, enough to last until the one after
        delivery_day = _next_delivery_day(d, closed, weekdays)
        if delivery_day == _next_open_day(d, closed) and delivery_day <= end:
            following = _next_delivery_day(delivery_day, closed, weekdays)
            avg = sum(recent_sales[-7:]) / max(len(recent_sales[-7:]), 1)
            still_good = sum(l.qty for l in lots if l.expiry > delivery_day)
            # stock expected to be left when the delivery arrives tomorrow morning
            at_arrival = max(0.0, still_good - avg * ((delivery_day - d).days - 1))
            qty = policy.order_qty(recent_sales, at_arrival, (following - delivery_day).days, case, shelf_life,
                                   **{**ctx, "delivery_day": delivery_day, "following": following})
            if qty:
                pending[delivery_day] = pending.get(delivery_day, 0) + qty

        d += timedelta(days=1)


def run(demand: pd.DataFrame, calendar: pd.DataFrame, start: date, end: date,
        policy=None, seed: int = config.SEED, store_ids=None, product_ids=None) -> dict:
    """Simulate stores x products (all, or only the ids given). Returns a dict of DataFrames."""
    policy = policy or HabitPolicy()
    rng = np.random.default_rng(seed)
    products = pd.read_csv(config.CONFIG_DIR / "products.csv")
    stores = pd.read_csv(config.CONFIG_DIR / "stores.csv")
    if store_ids:
        stores = stores[stores["store_id"].isin(store_ids)]
    if product_ids:
        products = products[products["product_id"].isin(product_ids)]
    closed = set(calendar.loc[calendar["store_closed"], "cal_date"])
    rec = Records()

    groups = dict(tuple(demand.groupby(["store_id", "product_id"])))
    for _, store in stores.iterrows():
        for _, product in products.iterrows():
            series = groups[(store["store_id"], product["product_id"])]
            simulate_series(store, product, series, closed, start, end, policy, rng, rec)
    return rec.to_frames()


def summary(frames: dict, products: pd.DataFrame) -> pd.Series:
    """Headline numbers: waste rate, waste cost, lost sales."""
    cost = products.set_index("product_id")["unit_cost_eur"]
    delivered = frames["deliveries"]["qty_received"].sum()
    wasted = frames["waste"]["qty"].sum()
    waste_cost = (frames["waste"]["qty"] * frames["waste"]["product_id"].map(cost)).sum()
    truth = frames["truth"]
    return pd.Series({
        "units_delivered": int(delivered),
        "units_sold": int(frames["sales"]["units_sold"].sum()),
        "units_wasted": int(wasted),
        "waste_rate_pct": round(100 * wasted / delivered, 1),
        "waste_cost_eur": round(waste_cost),
        "lost_sales_pct": round(100 * truth["lost_sales"].sum() / truth["true_demand"].sum(), 1),
    })


if __name__ == "__main__":
    import time

    from data_generator.calendar_nl import build_calendar
    from data_generator.demand import build_demand

    t0 = time.time()
    demand, _ = build_demand()
    cal = build_calendar()
    frames = run(demand, cal, config.START_DATE, config.GO_LIVE - timedelta(days=1))
    products = pd.read_csv(config.CONFIG_DIR / "products.csv")

    print(f"History {config.START_DATE} to {config.GO_LIVE - timedelta(days=1)}, "
          f"simulated in {time.time() - t0:.0f} s\n")
    for name, df in frames.items():
        print(f"  {name:<11} {len(df):>9,} rows")
    print("\nOld habits, whole history:")
    print(summary(frames, products).to_string())