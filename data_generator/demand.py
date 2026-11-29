"""Customer demand: how many units of each product customers WANT each day in each store.

This is the "true demand". Stores never see it directly: they only see sales, and
sales are lower when the shelf is empty. It is kept in data/simulation_truth/ for
evaluation only.

expected demand = base demand
                  x store size
                  x day factor        (weekday, holidays, Christmas Eve ...)
                  x season            (strawberries in summer, soup in winter)
                  x weather           (warmer or wetter than normal for the month)
                  x promotion lift    (discount weeks)
true demand     = a random whole number around the expected demand
"""
import numpy as np
import pandas as pd

from data_generator import config
from data_generator.calendar_nl import build_calendar
from data_generator.weather import build_weather

# --- Seasons: (strength, peak month). 0.3 = +30% at the peak, -30% six months later.
SEASON_BY_CATEGORY = {
    "fruit": (0.25, 7), "vegetables": (0.10, 7), "bakery": (0.00, 1),
    "dairy": (0.00, 1), "meat_fish": (0.05, 7), "ready_meals": (0.10, 1),
}
SEASON_BY_PRODUCT = {                     # products with a stronger own season
    "P01": (0.60, 6),                     # strawberries: June
    "P08": (0.30, 7),                     # mixed salad: summer
    "P29": (0.35, 7),                     # sausages: barbecue season
    "P35": (0.50, 1),                     # soup: winter
}

# --- Weather: % change in demand per degree warmer than normal for that month.
TEMP_EFFECT_BY_CATEGORY = {"fruit": 0.02, "vegetables": 0.015, "meat_fish": 0.005}
TEMP_EFFECT_BY_PRODUCT = {"P01": 0.03, "P08": 0.03, "P29": 0.03, "P35": -0.04}
RAIN_EFFECT_PER_MM = -0.01                # heavy rain keeps shoppers at home ...
RAIN_EFFECT_MAX = -0.15                   # ... up to -15%

# --- Promotions
PROMO_WEEK_CHANCE = 0.06                  # about 3 promotion weeks per product per year
PROMO_DISCOUNTS = [20, 25, 30, 35]        # percent off
PROMO_LIFT_PER_PCT = 0.02                 # 25% off -> 1 + 0.02 * 25 = 1.5x demand

# --- Long-term trend and randomness
TREND_PER_YEAR = 0.015                    # stores grow 1.5% a year
NOISE_SHAPE = 8.0                         # lower = more random day-to-day swings


def load_products() -> pd.DataFrame:
    return pd.read_csv(config.CONFIG_DIR / "products.csv")


def load_stores() -> pd.DataFrame:
    return pd.read_csv(config.CONFIG_DIR / "stores.csv")


def build_promotions(products: pd.DataFrame, calendar: pd.DataFrame, rng) -> pd.DataFrame:
    """The `promotions` table: one-week discounts (Monday to Sunday) in all stores."""
    mondays = calendar.loc[calendar["weekday"] == 0, "cal_date"].tolist()
    rows = []
    for pid in products["product_id"]:
        for monday in mondays:
            if rng.random() < PROMO_WEEK_CHANCE:
                rows.append({
                    "promo_id": f"PR{len(rows) + 1:05d}",
                    "product_id": pid,
                    "store_id": "ALL",
                    "start_date": monday,
                    "end_date": monday + pd.Timedelta(days=6),
                    "discount_pct": int(rng.choice(PROMO_DISCOUNTS)),
                })
    return pd.DataFrame(rows)


def _season(products: pd.DataFrame, day_of_year: np.ndarray, product_ids: np.ndarray) -> np.ndarray:
    """Seasonal factor for each row, a smooth wave peaking in the product's best month."""
    strength = {}
    peak = {}
    for _, p in products.iterrows():
        s, m = SEASON_BY_PRODUCT.get(p["product_id"], SEASON_BY_CATEGORY[p["category"]])
        strength[p["product_id"]] = s
        peak[p["product_id"]] = (m - 0.5) * 30.4          # middle of the peak month, in days
    s = pd.Series(product_ids).map(strength).to_numpy()
    pk = pd.Series(product_ids).map(peak).to_numpy()
    return 1 + s * np.cos(2 * np.pi * (day_of_year - pk) / 365.25)


def build_demand(seed: int = config.SEED):
    """Return (demand, promotions). demand has one row per date x store x product."""
    rng = np.random.default_rng(seed)
    products, stores = load_products(), load_stores()
    calendar, weather = build_calendar(), build_weather()
    promotions = build_promotions(products, calendar, rng)

    # One row for every date x store x product
    grid = (calendar[["cal_date", "demand_factor"]]
            .merge(stores[["store_id", "size_factor"]], how="cross")
            .merge(products[["product_id", "category", "base_daily_demand"]], how="cross"))
    dates = pd.to_datetime(grid["cal_date"])

    # Weather: how much warmer than normal for this store and month, and how much rain
    w = weather.copy()
    w["month"] = pd.to_datetime(w["weather_date"]).dt.month
    w["temp_normal"] = w.groupby(["store_id", "month"])["temp_max_c"].transform("mean")
    w["temp_dev"] = w["temp_max_c"] - w["temp_normal"]
    grid = grid.merge(w[["store_id", "weather_date", "temp_dev", "precipitation_mm"]],
                      left_on=["store_id", "cal_date"], right_on=["store_id", "weather_date"], how="left")
    temp_effect = grid["product_id"].map(TEMP_EFFECT_BY_PRODUCT).fillna(
        grid["category"].map(TEMP_EFFECT_BY_CATEGORY)).fillna(0.0)
    weather_factor = (1 + temp_effect * grid["temp_dev"].fillna(0)).clip(0.5, 1.6)
    rain_factor = 1 + np.maximum(RAIN_EFFECT_PER_MM * np.maximum(grid["precipitation_mm"].fillna(0) - 2, 0),
                                 RAIN_EFFECT_MAX)

    # Promotions: discount for this product on this day (0 if none)
    grid["discount_pct"] = 0
    for _, pr in promotions.iterrows():
        mask = (grid["product_id"] == pr["product_id"]) & \
               (grid["cal_date"] >= pr["start_date"]) & (grid["cal_date"] <= pr["end_date"])
        grid.loc[mask, "discount_pct"] = pr["discount_pct"]
    promo_factor = 1 + PROMO_LIFT_PER_PCT * grid["discount_pct"]

    season = _season(products, dates.dt.day_of_year.to_numpy(), grid["product_id"].to_numpy())
    years = (dates - pd.Timestamp(config.START_DATE)).dt.days / 365.25
    trend = (1 + TREND_PER_YEAR) ** years

    expected = (grid["base_daily_demand"] * grid["size_factor"] * grid["demand_factor"]
                * season * weather_factor * rain_factor * promo_factor * trend)

    # Random customers: Poisson with extra day-to-day swings (gamma-Poisson)
    swing = rng.gamma(NOISE_SHAPE, 1 / NOISE_SHAPE, size=len(grid))
    true_demand = rng.poisson(expected * swing)

    demand = pd.DataFrame({
        "demand_date": grid["cal_date"],
        "store_id": grid["store_id"],
        "product_id": grid["product_id"],
        "expected_demand": expected.round(2),
        "true_demand": true_demand,
        "promo_flag": grid["discount_pct"] > 0,
        "discount_pct": grid["discount_pct"],
    })
    return demand, promotions


if __name__ == "__main__":
    demand, promotions = build_demand()

    truth_dir = config.DATA_DIR / "simulation_truth"
    ref_dir = config.DATA_DIR / "reference"
    truth_dir.mkdir(parents=True, exist_ok=True)
    demand.to_csv(truth_dir / "true_demand.csv", index=False)
    promotions.to_csv(ref_dir / "promotions.csv", index=False)

    print(f"{len(demand):,} demand rows, {len(promotions)} promotion weeks")
    print(f"Average units wanted per store per day: "
          f"{demand.groupby(['demand_date', 'store_id'])['true_demand'].sum().mean():,.0f}")
    d = pd.to_datetime(demand["demand_date"])
    straw = demand["product_id"] == "P01"
    print(f"Strawberries per store per day, June vs January: "
          f"{demand.loc[straw & (d.dt.month == 6), 'true_demand'].mean():.1f} vs "
          f"{demand.loc[straw & (d.dt.month == 1), 'true_demand'].mean():.1f}")
    promo = demand["promo_flag"]
    print(f"Average demand on promotion days vs normal days: "
          f"{demand.loc[promo, 'expected_demand'].mean():.1f} vs {demand.loc[~promo, 'expected_demand'].mean():.1f}")