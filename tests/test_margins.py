"""Checks on the three safety-margin rules, with a small made-up calibration (no simulation needed)."""
import pandas as pd

from evaluation import margins


def calibration():
    """Bread: rarely sold out under the old habit (0.3%), but very wasteful. Meat: sold out more often (2%).
    Old habits' budget for both together: 0.3% x 1000 + 2% x 1000 = 23 empty-shelf units."""
    rows = []
    for category, old_pct, lost, kg in [("bakery", 0.3, [20, 6, 2], [50, 80, 120]),
                                        ("meat_fish", 2.0, [30, 10, 4], [5, 10, 30])]:
        for z, l, k in zip([0.0, 1.0, 2.0], lost, kg):
            rows.append({"category": category, "z": z, "lost_sales": l, "true_demand": 1000, "discarded_kg": k,
                         "units_delivered": 1000, "units_discarded": k, "waste_rate_pct": k / 10,
                         "lost_sales_pct": l / 10, "old_habits_lost_sales_pct": old_pct,
                         "old_habits_waste_rate_pct": 5.0})
    return pd.DataFrame(rows)


def test_per_category_copies_breads_very_low_empty_shelves():
    # bread may only run out 3 times -> needs z = 2 (120 kg); meat 20 times -> z = 1
    assert margins.choose_margins(calibration(), "per_category") == {"bakery": 2.0, "meat_fish": 1.0}


def test_total_trades_between_categories_and_wastes_less():
    cal = calibration()
    total = margins.choose_margins(cal, "total")
    assert total == {"bakery": 1.0, "meat_fish": 1.0}         # 6 + 10 = 16 empty <= 23, only 90 kg
    _, t_total = margins.describe(cal, total)
    _, t_strict = margins.describe(cal, margins.choose_margins(cal, "per_category"))
    assert t_total["discarded_kg"] < t_strict["discarded_kg"]
    assert t_total["lost_sales_pct"] <= t_total["old_lost_sales_pct"]   # still no more empty shelves overall


def test_single_uses_one_margin_for_all():
    z = margins.choose_margins(calibration(), "single")
    assert len(set(z.values())) == 1
    