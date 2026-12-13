"""Step 10: replay go-live to end of simulation with and without FreshTrack, and report the impact.

    python scripts/run_impact_replay.py --quick --workers 2             1 seed (first look)
    python scripts/run_impact_replay.py --workers 2                     3 seeds (the result to report)
    python scripts/run_impact_replay.py --margins-only                  show the margins each rule picks (instant)
    python scripts/run_impact_replay.py --quick --reuse-calibration     skip the calibration, use the saved one
    python scripts/run_impact_replay.py --margin-rule single            single | per_category | total (default)
    python scripts/run_impact_replay.py --report-only                   rewrite the report from saved runs

By default runs use all CPU cores but one. Each parallel run loads its own copy of the data and the
model (several hundred MB), so on a laptop with little free memory use --workers 2 (or 1).
How the safety margins are chosen: see evaluation/margins.py.

Writes to data/evaluation/:
    impact_runs.csv              every scenario x seed with all measures
    impact_summary.csv           mean (and min-max over seeds) per scenario, plus the change vs old habits
    impact_by_category.csv       waste and empty shelves per category per scenario
    calibration.csv              all categories together, per safety margin z (Sep-Nov 2026, separate model)
    calibration_by_category.csv  the same per category: the margins are chosen from this
    chosen_margins.csv           the margin per category that was used, and the rule
    impact_report.md             the numbers in words, with every assumption printed
"""
import argparse
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_generator import config  # noqa: E402
from evaluation import margins, replay  # noqa: E402

OUT = config.ROOT / "data" / "evaluation"
BACKFILL = config.ROOT / "data" / "landing" / "backfill"
CALIBRATION_GO_LIVE = date(2026, 9, 1)


def load_history():
    read = lambda name: pd.read_csv(BACKFILL / f"{name}.csv")                       # noqa: E731
    return read("sales_daily"), read("calendar_nl"), read("promotions"), read("products"), read("weather_daily")


def show_margins(cal_cat: pd.DataFrame, z: dict, rule: str) -> None:
    rows, tot = margins.describe(cal_cat, z)
    print(f"\n     safety margin per category, rule '{rule}' (calibration period Sep-Nov 2026):")
    for r in rows.itertuples():
        print(f"       {r.category:<12} z = {r.z:<4}  waste {r.waste_rate_pct:5.2f}% (old {r.old_habits_waste_rate_pct:5.2f}%)  "
              f"empty shelves {r.lost_sales_pct:.2f}% (old {r.old_habits_lost_sales_pct:.2f}%)  {r.discarded_kg:,.0f} kg")
    print(f"       {'ALL':<12}           waste {tot['waste_rate_pct']:5.2f}%               "
          f"empty shelves {tot['lost_sales_pct']:.2f}% (old {tot['old_lost_sales_pct']:.2f}%)  {tot['discarded_kg']:,.0f} kg")


def margins_only() -> None:
    """Show what each rule would choose, from the saved calibration (no simulation)."""
    cal_cat = pd.read_csv(OUT / "calibration_by_category.csv")
    for rule in margins.RULES:
        show_margins(cal_cat, margins.choose_margins(cal_cat, rule), rule)
    print()


def report_only(rule: str) -> None:
    """Rebuild the summary and report from the saved runs, without simulating again."""
    runs = pd.read_csv(OUT / "impact_runs.csv")
    cal = pd.read_csv(OUT / "calibration.csv")
    cal_cat = pd.read_csv(OUT / "calibration_by_category.csv")
    cats = pd.read_csv(OUT / "impact_by_category.csv")
    z = margins.choose_margins(cal_cat, rule)
    summary = summarise(runs)
    summary.to_csv(OUT / "impact_summary.csv")
    report = write_report(summary, cats, cal, z, rule, sorted(runs["seed"].unique().tolist()))
    (OUT / "impact_report.md").write_text(report, encoding="utf-8")
    print(report)


def calibrate(seeds, workers, t0):
    """Run old habits + every z on Sep-Nov 2026 (model trained up to 1 Sep 2026). Saves both calibration files."""
    sales, cal_csv, promos, products, weather = load_history()
    model_cal, panel_cal = replay.train_model(sales, cal_csv, promos, products, weather, CALIBRATION_GO_LIVE)
    cal_start, cal_end = CALIBRATION_GO_LIVE - timedelta(days=400), config.GO_LIVE - timedelta(days=1)
    grid = replay.REPLAY["service_z_grid"]
    jobs = [("old_habits", seeds[0], cal_start, cal_end, 0.0)] + \
           [("freshtrack", seeds[0], cal_start, cal_end, z) for z in grid]
    results = []
    for job, res in zip(jobs, replay.run_parallel(jobs, model_cal, panel_cal, CALIBRATION_GO_LIVE, workers)):
        results.append(res)
        label = "old habits" if job[0] == "old_habits" else f"z = {job[4]}"
        print(f"     calibration run done: {label:<11} ({time.time() - t0:.0f} s since start)")

    cal_base, cal_base_cat = results[0][2], results[0][3]
    cal_table = pd.DataFrame([{"z": job[4], "waste_rate_pct": m["waste_rate_pct"], "lost_sales_pct": m["lost_sales_pct"]}
                              for job, (_, _, m, _) in zip(jobs[1:], results[1:])])
    cal_table["old_habits_lost_sales_pct"] = cal_base["lost_sales_pct"]
    cal_table["old_habits_waste_rate_pct"] = cal_base["waste_rate_pct"]
    cal_table.to_csv(OUT / "calibration.csv", index=False)

    old = cal_base_cat[["category", "lost_sales_pct", "waste_rate_pct"]].rename(
        columns={"lost_sales_pct": "old_habits_lost_sales_pct", "waste_rate_pct": "old_habits_waste_rate_pct"})
    cal_cat = pd.concat([cat.assign(z=job[4]) for job, (_, _, _, cat) in zip(jobs[1:], results[1:])], ignore_index=True)
    cal_cat = cal_cat.merge(old, on="category")
    cal_cat.to_csv(OUT / "calibration_by_category.csv", index=False)
    return cal_table, cal_cat


def main(quick: bool, workers=None, rule: str = "total", reuse_calibration: bool = False) -> None:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    seeds = replay.REPLAY["seeds"][:1] if quick else replay.REPLAY["seeds"]
    warmup = date.fromisoformat(str(replay.REPLAY["warmup_start"]))

    if reuse_calibration and (OUT / "calibration_by_category.csv").exists():
        print("1/3  Using the saved calibration (calibration_by_category.csv) ...")
        cal_table = pd.read_csv(OUT / "calibration.csv")
        cal_cat = pd.read_csv(OUT / "calibration_by_category.csv")
    else:
        print("1/3  Calibrating the safety margins on Sep-Nov 2026 (model trained up to 1 Sep 2026) ...")
        cal_table, cal_cat = calibrate(seeds, workers, t0)
    z = margins.choose_margins(cal_cat, rule)
    show_margins(cal_cat, z, rule)
    pd.DataFrame({"category": list(z), "z": list(z.values()), "rule": rule}).to_csv(OUT / "chosen_margins.csv", index=False)
    print()

    print(f"2/3  Replaying {config.GO_LIVE} to {config.END_DATE}: {len(replay.SCENARIOS)} scenarios x {len(seeds)} seeds ...")
    sales, cal_csv, promos, products, weather = load_history()
    model, panel = replay.train_model(sales, cal_csv, promos, products, weather, config.GO_LIVE)
    jobs = [(name, seed, warmup, config.END_DATE, z) for seed in seeds for name in replay.SCENARIOS]
    runs, cats = [], []
    for name, seed, m, cat in replay.run_parallel(jobs, model, panel, config.GO_LIVE, workers):
        runs.append({"scenario": name, "seed": seed, **m})
        cats.append(cat.assign(scenario=name, seed=seed))
        print(f"     seed {seed}  {name:<16} waste {m['waste_rate_pct']:.2f}%  lost sales {m['lost_sales_pct']:.2f}%  "
              f"({time.time() - t0:.0f} s since start)")

    print("\n3/3  Summarising ...")
    runs = pd.DataFrame(runs)
    runs.to_csv(OUT / "impact_runs.csv", index=False)
    summary = summarise(runs)
    summary.to_csv(OUT / "impact_summary.csv")
    cat = (pd.concat(cats).drop(columns="seed")
           .groupby(["scenario", "category"], as_index=False).mean(numeric_only=True))
    cat.to_csv(OUT / "impact_by_category.csv", index=False)
    report = write_report(summary, cat, cal_table, z, rule, seeds)
    (OUT / "impact_report.md").write_text(report, encoding="utf-8")
    print(report)
    print(f"Done in {time.time() - t0:.0f} s. Files in {OUT}")


def summarise(runs: pd.DataFrame) -> pd.DataFrame:
    measures = [c for c in runs.columns if c not in ("scenario", "seed")]
    mean = runs.groupby("scenario")[measures].mean().reindex(replay.SCENARIOS)
    lo = runs.groupby("scenario")[measures].min().reindex(replay.SCENARIOS).add_suffix("_min")
    hi = runs.groupby("scenario")[measures].max().reindex(replay.SCENARIOS).add_suffix("_max")
    base = mean.loc["old_habits"]
    change = (mean - base).add_suffix("_vs_old")
    return pd.concat([mean, lo, hi, change], axis=1)


RULE_TEXT = {
    "single": "one z for every product: the smallest z whose empty shelves (all categories together) are no worse than the old habits",
    "per_category": "each category its own z: the smallest z whose empty shelves in that category are no worse than the old habits",
    "total": "each category its own z, chosen together: the combination with the fewest kg thrown away while empty shelves "
             "for all categories together are no worse than the old habits",
}


def write_report(s: pd.DataFrame, cats: pd.DataFrame, cal: pd.DataFrame, z: dict, rule: str, seeds) -> str:
    o, f = s.loc["old_habits"], s.loc["freshtrack"]
    pct = lambda new, old: 100 * (new - old) / old if old else float("nan")      # noqa: E731
    lines = [
        "# FreshTrack impact replay",
        "",
        f"Period: {config.GO_LIVE} to {config.END_DATE} (4 stores, 35 products). "
        f"Same customer demand in every scenario; {len(seeds)} random seed(s): {seeds}.",
        "",
        "| Scenario | Waste rate | Discarded kg | Discarded EUR | Donated kg | CO2e discarded (t) | Lost sales | Gross margin EUR |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name in replay.SCENARIOS:
        r = s.loc[name]
        lines.append(f"| {name} | {r['waste_rate_pct']:.2f}% | {r['discarded_kg']:,.0f} | {r['discarded_cost_eur']:,.0f} | "
                     f"{r['donated_kg']:,.0f} | {r['discarded_co2e_kg'] / 1000:,.1f} | {r['lost_sales_pct']:.2f}% | "
                     f"{r['gross_margin_eur']:,.0f} |")
    lines += [
        "",
        "## FreshTrack vs old habits",
        f"- Discarded food (thrown away): {o['discarded_kg']:,.0f} kg -> {f['discarded_kg']:,.0f} kg "
        f"({pct(f['discarded_kg'], o['discarded_kg']):+.0f}%), worth EUR {o['discarded_cost_eur'] - f['discarded_cost_eur']:,.0f} at cost price.",
        "- That drop has two parts:",
        f"  - Unsold food (discarded + donated): {o['discarded_kg'] + o['donated_kg']:,.0f} kg -> "
        f"{f['discarded_kg'] + f['donated_kg']:,.0f} kg ({pct(f['discarded_kg'] + f['donated_kg'], o['discarded_kg'] + o['donated_kg']):+.0f}%): "
        "food that was sold (earlier discounts) or never ordered (forecast).",
        f"  - Food rescued: {f['donated_kg']:,.0f} kg given to the food bank instead of the bin "
        f"(assumes the food bank collects {replay.REPLAY['foodbank_collect_share']:.0%} of what is offered).",
        f"- Worst case, if the food bank collected nothing: discarded would be about "
        f"{f['discarded_kg'] + f['donated_kg']:,.0f} kg ({pct(f['discarded_kg'] + f['donated_kg'], o['discarded_kg']):+.0f}% vs old habits).",
        f"- CO2e of discarded food: {o['discarded_co2e_kg'] / 1000:,.1f} t -> {f['discarded_co2e_kg'] / 1000:,.1f} t "
        f"(plus {f['donated_co2e_kg'] / 1000:,.1f} t embedded in donated food that is eaten instead of thrown away).",
        f"- Lost sales (empty shelf): {o['lost_sales_pct']:.2f}% -> {f['lost_sales_pct']:.2f}%.",
        f"- Gross margin (revenue minus cost of goods delivered): EUR {f['gross_margin_eur'] - o['gross_margin_eur']:+,.0f}.",
        "",
        "## Which part does what",
        "- forecast_orders shows the effect of ordering with the ML forecast alone.",
        "- alerts_only shows the effect of acting on the alerts alone (earlier discounts, donations).",
        "- freshtrack combines both.",
        "",
        "## Thrown away per category (kg) and empty shelves",
        "",
        "| Category | " + " | ".join(replay.SCENARIOS) + " | Safety margin z |",
        "|---|" + "---|" * len(replay.SCENARIOS) + "---|",
    ]
    kg = cats.pivot_table(index="category", columns="scenario", values="discarded_kg").reindex(columns=replay.SCENARIOS)
    ls = cats.pivot_table(index="category", columns="scenario", values="lost_sales_pct").reindex(columns=replay.SCENARIOS)
    for category in kg.index:
        cells = [f"{kg.loc[category, sc]:,.0f} kg ({ls.loc[category, sc]:.2f}% empty)" for sc in replay.SCENARIOS]
        lines.append(f"| {category} | " + " | ".join(cells) + f" | {z.get(category, float('nan'))} |")
    lines += ["", "## Spread over seeds (min to max)"]
    for name in replay.SCENARIOS:
        r = s.loc[name]
        lines.append(f"- {name}: waste {r['waste_rate_pct_min']:.2f}-{r['waste_rate_pct_max']:.2f}%, "
                     f"lost sales {r['lost_sales_pct_min']:.2f}-{r['lost_sales_pct_max']:.2f}%")
    z_text = ", ".join(f"{c} {v}" for c, v in sorted(z.items()))
    lines += [
        "",
        "## Assumptions (change them in config/impact.yml and run again)",
        f"- Safety margin rule '{rule}': {RULE_TEXT[rule]}. Chosen on Sep-Nov 2026 with a model trained up to "
        f"1 Sep 2026 (calibration_by_category.csv). Margins used: {z_text}.",
        f"- The food bank collects {replay.REPLAY['foodbank_collect_share']:.0%} of offered donatable leftovers; "
        "use-by food only on its last day, before closing.",
        f"- FreshTrack discounts at-risk lots {replay.REPLAY['markdown_pct']}% one day before expiry (old habit: 35% on the last day). "
        "In the simulator, discounted packs attract extra bargain hunters; this assumption comes from the simulator, "
        "not from real stores, so the alerts_only and freshtrack results depend on it. forecast_orders does not.",
        "- The ML model is trained once at go-live and not retrained during the replay (the live pipeline retrains daily): conservative.",
        "- Suppliers still deliver full cases in every scenario.",
        f"- CO2e factors: {replay.IMPACT['co2']['source']}. Lower factor used for mixed products; disposal emissions excluded: conservative.",
        "- This is a simulation: the stores, customers and their behaviour are modelled, not real. The result shows what the method "
        "can achieve under these assumptions, not a measured saving.",
    ]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="FreshTrack impact replay")
    parser.add_argument("--quick", action="store_true", help="1 seed instead of 3")
    parser.add_argument("--workers", type=int, default=None, help="parallel runs (default: CPU cores - 1)")
    parser.add_argument("--margin-rule", choices=margins.RULES, default="total",
                        help="how the safety margin per category is chosen (see evaluation/margins.py)")
    parser.add_argument("--reuse-calibration", action="store_true", help="use the saved calibration instead of running it")
    parser.add_argument("--margins-only", action="store_true", help="only show the margins each rule picks")
    parser.add_argument("--report-only", action="store_true", help="rewrite the report from saved runs")
    args = parser.parse_args()
    if args.margins_only:
        margins_only()
    elif args.report_only:
        report_only(args.margin_rule)
    else:
        main(args.quick, args.workers, args.margin_rule, args.reuse_calibration)