"""How the safety margin z is chosen for the replay (on the calibration period only).

Three rules, compared in step 7:

  single        One z for every product: the smallest z whose empty shelves (all categories together)
                are no worse than the old habits.                                  (the original rule)
  per_category  Each category its own z: the smallest z whose empty shelves IN THAT CATEGORY are no
                worse than the old habits in that category. Strict: it copies the old habit's
                service level per category, including bread's very low (and very wasteful) one.
  total         Each category its own z, chosen together: the combination that throws away the fewest
                kg in total, while empty shelves for ALL categories together stay no worse than the old
                habits. A category may run out a little more often if another runs out less.

Input: calibration_by_category.csv, one row per category x z with the columns written by
scripts/run_impact_replay.py (discarded_kg, lost_sales, true_demand, units_delivered, units_discarded,
waste_rate_pct, lost_sales_pct, old_habits_lost_sales_pct, old_habits_waste_rate_pct).
Customer demand is the same in every run, so true_demand per category is the same for every z.
"""
import numpy as np
import pandas as pd

RULES = ("single", "per_category", "total")


def _old_lost_units(cal_cat: pd.DataFrame) -> float:
    """Empty-shelf units of the old habits, all categories together (the budget)."""
    first = cal_cat.drop_duplicates("category")
    return float((first["old_habits_lost_sales_pct"] / 100 * first["true_demand"]).sum())


def choose_single(cal_cat: pd.DataFrame) -> dict:
    totals = cal_cat.groupby("z")["lost_sales"].sum().sort_index()
    ok = totals[totals <= _old_lost_units(cal_cat) + 1e-9]
    if ok.empty:
        raise RuntimeError("No z in service_z_grid keeps empty shelves at the old-habits level; add larger values")
    z = float(ok.index.min())
    return {c: z for c in sorted(cal_cat["category"].unique())}


def choose_per_category(cal_cat: pd.DataFrame) -> dict:
    chosen = {}
    for category, g in cal_cat.groupby("category"):
        ok = g[g["lost_sales_pct"] <= g["old_habits_lost_sales_pct"] + 1e-9]
        chosen[category] = float(ok["z"].min()) if not ok.empty else float(g["z"].max())
    return chosen


def choose_total(cal_cat: pd.DataFrame) -> dict:
    """Try every combination of margins; keep the one with the fewest kg thrown away within the budget."""
    categories = sorted(cal_cat["category"].unique())
    tables = [cal_cat[cal_cat["category"] == c].sort_values("z").reset_index(drop=True) for c in categories]
    lost, kg = np.zeros(1), np.zeros(1)
    for t in tables:                                   # every combination, as flat arrays
        lost = np.add.outer(lost, t["lost_sales"].to_numpy(dtype=float)).ravel()
        kg = np.add.outer(kg, t["discarded_kg"].to_numpy(dtype=float)).ravel()
    ok = lost <= _old_lost_units(cal_cat) + 1e-9
    if not ok.any():
        return choose_single(cal_cat)
    best = np.flatnonzero(ok)[np.argmin(kg[ok])]
    picks = np.unravel_index(best, [len(t) for t in tables])
    return {c: float(t.loc[i, "z"]) for c, t, i in zip(categories, tables, picks)}


def choose_margins(cal_cat: pd.DataFrame, rule: str = "total") -> dict:
    if rule not in RULES:
        raise ValueError(f"rule must be one of {RULES}, got {rule!r}")
    return {"single": choose_single, "per_category": choose_per_category, "total": choose_total}[rule](cal_cat)


def describe(cal_cat: pd.DataFrame, z: dict) -> tuple[pd.DataFrame, dict]:
    """The chosen row per category, plus totals for all categories (calibration period)."""
    rows = pd.concat([cal_cat[(cal_cat["category"] == c) & (cal_cat["z"] == v)] for c, v in sorted(z.items())])
    first = cal_cat.drop_duplicates("category")
    old_kg_rows = None
    totals = {
        "discarded_kg": float(rows["discarded_kg"].sum()),
        "waste_rate_pct": 100 * float(rows["units_discarded"].sum()) / max(float(rows["units_delivered"].sum()), 1),
        "lost_sales_pct": 100 * float(rows["lost_sales"].sum()) / max(float(rows["true_demand"].sum()), 1),
        "old_lost_sales_pct": 100 * _old_lost_units(cal_cat) / max(float(first["true_demand"].sum()), 1),
    }
    del old_kg_rows
    return rows, totals