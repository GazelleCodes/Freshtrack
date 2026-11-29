"""The validation rulebook as code: the BLOCK rules checked before upload to Bronze.

Each table has a Pandera schema: required columns, types, empty values, allowed
values and ranges. If any of these fail, the folder must not be loaded.
Softer WARN rules (unusual prices, volumes, weather ranges) are checked later in
the Silver layer, where suspicious rows are quarantined instead of stopping the run.
"""
import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

DATE_TYPES = ["TGT", "THT", "NONE"]


def _date(nullable: bool = False) -> Column:
    return Column(pa.DateTime, coerce=True, nullable=nullable)


def _id() -> Column:
    return Column(str, Check.str_length(min_value=1), nullable=False)


SCHEMAS = {
    "sales_daily": DataFrameSchema({
        "sale_date": _date(),
        "store_id": _id(),
        "product_id": _id(),
        "units_sold": Column(int, Check.ge(0), coerce=True),
        "revenue_eur": Column(float, Check.ge(0), coerce=True),
        "avg_price_eur": Column(float, Check.ge(0), coerce=True),
        "promo_flag": Column(bool, coerce=True),
    }, unique=["sale_date", "store_id", "product_id"], strict=True, ordered=True),

    "inventory_snapshot": DataFrameSchema({
        "snapshot_date": _date(),
        "store_id": _id(),
        "product_id": _id(),
        "lot_id": _id(),
        "received_date": _date(),
        "date_type": Column(str, Check.isin(DATE_TYPES)),
        "expiry_date": _date(),
        "expiry_estimated": Column(bool, coerce=True),
        "qty_on_hand": Column(int, Check.ge(0), coerce=True),
    }, checks=[
        Check(lambda df: df["received_date"] <= df["snapshot_date"], error="received after the stock count"),
        Check(lambda df: df["expiry_date"] >= df["received_date"], error="expires before it was received"),
        Check(lambda df: (df["date_type"] == "NONE") == df["expiry_estimated"],
              error="expiry_estimated must be true exactly for date_type NONE"),
    ], unique=["snapshot_date", "store_id", "lot_id"], strict=True, ordered=True),

    "deliveries": DataFrameSchema({
        "delivery_date": _date(),
        "store_id": _id(),
        "product_id": _id(),
        "lot_id": _id(),
        "qty_received": Column(int, Check.gt(0), coerce=True),
        "date_type": Column(str, Check.isin(DATE_TYPES)),
        "expiry_date": _date(),
    }, checks=[
        Check(lambda df: df["expiry_date"] > df["delivery_date"], error="expires on or before delivery"),
    ], unique=["store_id", "lot_id"], strict=True, ordered=True),

    "waste_log": DataFrameSchema({
        "waste_date": _date(),
        "store_id": _id(),
        "product_id": _id(),
        "lot_id": _id(),
        "qty": Column(int, Check.gt(0), coerce=True),
        "outcome": Column(str, Check.isin(["discarded", "donated"])),
        "reason": Column(str, nullable=True),            # allowed reasons: WARN rule, checked in Silver
    }, strict=True, ordered=True),

    "markdowns": DataFrameSchema({
        "markdown_date": _date(),
        "store_id": _id(),
        "product_id": _id(),
        "lot_id": _id(),
        "discount_pct": Column(float, Check.in_range(0, 100, include_min=False, include_max=False), coerce=True),
        "units_marked": Column(int, coerce=True),        # > 0 is a WARN rule
    }, strict=True, ordered=True),

    "promotions": DataFrameSchema({
        "promo_id": _id(),
        "product_id": _id(),
        "store_id": _id(),
        "start_date": _date(),
        "end_date": _date(),
        "discount_pct": Column(float, Check.in_range(0, 100, include_max=False), coerce=True),
    }, checks=[
        Check(lambda df: df["start_date"] <= df["end_date"], error="promotion ends before it starts"),
    ], unique=["promo_id"], strict=True, ordered=True),

    "weather_daily": DataFrameSchema({                   # all weather ranges are WARN rules
        "weather_date": _date(),
        "store_id": _id(),
        "temp_max_c": Column(float, coerce=True, nullable=True),
        "precipitation_mm": Column(float, coerce=True, nullable=True),
        "sunshine_hours": Column(float, coerce=True, nullable=True),
    }, strict=True, ordered=True),

    "calendar_nl": DataFrameSchema({
        "cal_date": _date(),
        "is_holiday": Column(bool, coerce=True),
        "holiday_name": Column(str, nullable=True),
        "store_closed": Column(bool, coerce=True),
    }, unique=["cal_date"], strict=True, ordered=True),

    "stores": DataFrameSchema({
        "store_id": _id(),
        "store_name": Column(str),
        "city": Column(str),
        "latitude": Column(float, coerce=True),
        "longitude": Column(float, coerce=True),
        "manager_email": Column(str, Check.str_contains("@")),   # alerts are sent here
    }, unique=["store_id"], strict=True, ordered=True),

    "products": DataFrameSchema({
        "product_id": _id(),
        "product_name": Column(str),
        "category": Column(str),
        "date_type": Column(str, Check.isin(DATE_TYPES)),
        "shelf_life_days": Column(int, Check.in_range(1, 30), coerce=True),
        "case_size": Column(int, Check.gt(0), coerce=True),
        "unit_cost_eur": Column(float, Check.gt(0), coerce=True),
        "unit_price_eur": Column(float, coerce=True),            # >= cost is a WARN rule
        "weight_kg": Column(float, Check.gt(0), coerce=True),
        "donatable": Column(bool, coerce=True),
    }, unique=["product_id"], strict=True, ordered=True),

    "alert_actions": DataFrameSchema({                   # coerce: the file is often empty (header only)
        "action_id": Column(str, coerce=True, nullable=True),
        "alert_id": Column(str, coerce=True, nullable=True),
        "store_id": Column(str, coerce=True, nullable=True),
        "action": Column(str, Check.isin(["discounted", "donated", "reordered", "ignored"]),
                         coerce=True, nullable=True),
        "units": Column(float, coerce=True, nullable=True),
        "action_at": _date(nullable=True),
        "donated_before_expiry": Column(object, nullable=True),
    }, strict=True, ordered=True),
}

TABLES = list(SCHEMAS)

# Which date column must match the folder date, and how many days before it
DATE_RULES = {
    "sales_daily": ("sale_date", 1),            # yesterday's sales
    "waste_log": ("waste_date", 1),
    "markdowns": ("markdown_date", 1),
    "weather_daily": ("weather_date", 1),
    "inventory_snapshot": ("snapshot_date", 0),  # today's 06:00 stock count
    "deliveries": ("delivery_date", 0),
}

# Tables that must never be empty on a day the stores were open
MUST_HAVE_ROWS = ["sales_daily", "inventory_snapshot", "stores", "products", "calendar_nl"]