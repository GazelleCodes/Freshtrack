"""Step 10: replay go-live to end of simulation with and without FreshTrack, and report the impact.

    python scripts/run_impact_replay.py            full run: 4 scenarios x 3 seeds
    python scripts/run_impact_replay.py --quick    1 seed, for a first look
    python scripts/run_impact_replay.py --quick --workers 2    limit parallel runs (less memory)

By default runs use all CPU cores but one. Each parallel run loads its own copy of the data and the
model (several hundred MB), so on a laptop with little free memory use --workers 2 (or 1).
The calibration (8 runs) always happens, also with --quick; each run takes a few minutes.

Writes to data/evaluation/:
    impact_runs.csv        every scenario x seed with all measures
    impact_summary.csv     mean (and min-max over seeds) per scenario, plus the change vs old habits
    impact_by_category.csv discarded kg per category per scenario
    calibration.csv        how the safety margin z was chosen (Sep-Nov 2026, separate model)
    impact_report.md       the numbers in words, with every assumption printed
"""
import argparse
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_generator import config  # noqa: E402
from evaluation import replay  # noqa: E402

OUT = config.ROOT / "data" / "evaluation"
BACKFILL = config.ROOT / "data" / "landing" / "backfill"
CALIBRATION_GO_LIVE = date(2026, 9, 1)


def load_history():
    read = lambda name: pd.read_csv(BACKFILL / f"{name}.csv")                       # noqa: E731
    return read("sales_daily"), read("calendar_nl"), read("promotions"), read("products"), read("weather_daily")


def report_only() -> None:
    """Rebuild the summary and report from the saved runs, without simulating again."""
    runs = pd.read_csv(OUT / "impact_runs.csv")
    cal = pd.read_csv(OUT / "calibration.csv")
    z = replay.choose_z(cal, cal["old_habits_lost_sales_pct"].iloc[0])
    summary = summarise(runs)
    summary.to_csv(OUT / "impact_summary.csv")
    report = write_report(summary, runs, cal, z, sorted(runs["seed"].unique().tolist()))
    (OUT / "impact_report.md").write_text(report, encoding="utf-8")
    print(report)


def main(quick: bool, workers=None) -> None:
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    seeds = replay.REPLAY["seeds"][:1] if quick else replay.REPLAY["seeds"]
    warmup = date.fromisoformat(str(replay.REPLAY["warmup_start"]))
    sales, cal_csv, promos, products, weather = load_history()

    print("1/3  Choosing the safety margin on Sep-Nov 2026 (model trained up to 1 Sep 2026) ...")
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
    cal_base = results[0][2]
    cal_table = pd.DataFrame([{"z": job[4], "waste_rate_pct": m["waste_rate_pct"], "lost_sales_pct": m["lost_sales_pct"]}
                              for job, (_, _, m, _) in zip(jobs[1:], results[1:])])
    cal_table["old_habits_lost_sales_pct"] = cal_base["lost_sales_pct"]
    cal_table["old_habits_waste_rate_pct"] = cal_base["waste_rate_pct"]
    cal_table.to_csv(OUT / "calibration.csv", index=False)
    print(cal_table.round(2).to_string(index=False))
    z = replay.choose_z(cal_table, cal_base["lost_sales_pct"])
    print(f"     chosen z = {z} (smallest margin with lost sales no worse than old habits)\n")

    print(f"2/3  Replaying {config.GO_LIVE} to {config.END_DATE}: {len(replay.SCENARIOS)} scenarios x {len(seeds)} seeds ...")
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
    cat = pd.concat(cats).groupby(["scenario", "category"], as_index=False)["discarded_kg"].mean()
    cat.to_csv(OUT / "impact_by_category.csv", index=False)
    report = write_report(summary, runs, cal_table, z, seeds)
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


def write_report(s: pd.DataFrame, runs: pd.DataFrame, cal: pd.DataFrame, z: float, seeds) -> str:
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
        f"- That drop has two parts:",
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
        "## Spread over seeds (min to max)",
    ]
    for name in replay.SCENARIOS:
        r = s.loc[name]
        lines.append(f"- {name}: waste {r['waste_rate_pct_min']:.2f}-{r['waste_rate_pct_max']:.2f}%, "
                     f"lost sales {r['lost_sales_pct_min']:.2f}-{r['lost_sales_pct_max']:.2f}%")
    lines += [
        "",
        "## Assumptions (change them in config/impact.yml and run again)",
        f"- Safety margin z = {z}, chosen on Sep-Nov 2026 with a model trained up to 1 Sep 2026 "
        "(smallest z whose lost sales are no worse than the old habits). Calibration table in calibration.csv.",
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
    parser.add_argument("--report-only", action="store_true", help="rewrite the report from saved runs")
    parser.add_argument("--workers", type=int, default=None, help="parallel runs (default: CPU cores - 1)")
    args = parser.parse_args()
    report_only() if args.report_only else main(args.quick, args.workers)