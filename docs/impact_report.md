# FreshTrack impact replay

Period: 2026-12-01 to 2027-06-30 (4 stores, 35 products). Same customer demand in every scenario; 3 random seed(s): [42, 43, 44].

| Scenario | Waste rate | Discarded kg | Discarded EUR | Donated kg | CO2e discarded (t) | Lost sales | Gross margin EUR |
|---|---|---|---|---|---|---|---|
| old_habits | 5.67% | 12,401 | 39,692 | 0 | 63.1 | 1.35% | 643,365 |
| forecast_orders | 5.31% | 10,687 | 31,752 | 0 | 50.8 | 1.11% | 650,361 |
| alerts_only | 3.49% | 7,376 | 25,201 | 5,226 | 27.8 | 1.37% | 632,640 |
| freshtrack | 2.66% | 5,460 | 16,867 | 4,203 | 19.8 | 1.13% | 644,357 |

## FreshTrack vs old habits
- Discarded food (thrown away): 12,401 kg -> 5,460 kg (-56%), worth EUR 22,824 at cost price.
- That drop has two parts:
  - Unsold food (discarded + donated): 12,401 kg -> 9,662 kg (-22%): food that was sold (earlier discounts) or never ordered (forecast).
  - Food rescued: 4,203 kg given to the food bank instead of the bin (assumes the food bank collects 60% of what is offered).
- Worst case, if the food bank collected nothing: discarded would be about 9,662 kg (-22% vs old habits).
- CO2e of discarded food: 63.1 t -> 19.8 t (plus 22.6 t embedded in donated food that is eaten instead of thrown away).
- Lost sales (empty shelf): 1.35% -> 1.13%.
- Gross margin (revenue minus cost of goods delivered): EUR +992.

## Which part does what
- forecast_orders shows the effect of ordering with the ML forecast alone.
- alerts_only shows the effect of acting on the alerts alone (earlier discounts, donations).
- freshtrack combines both.

## Spread over seeds (min to max)
- old_habits: waste 5.62-5.75%, lost sales 1.34-1.36%
- forecast_orders: waste 5.28-5.33%, lost sales 1.09-1.13%
- alerts_only: waste 3.43-3.61%, lost sales 1.35-1.40%
- freshtrack: waste 2.65-2.66%, lost sales 1.12-1.13%

## Assumptions (change them in config/impact.yml and run again)
- Safety margin z = 2.0, chosen on Sep-Nov 2026 with a model trained up to 1 Sep 2026 (smallest z whose lost sales are no worse than the old habits). Calibration table in calibration.csv.
- The food bank collects 60% of offered donatable leftovers; use-by food only on its last day, before closing.
- FreshTrack discounts at-risk lots 50% one day before expiry (old habit: 35% on the last day). In the simulator, discounted packs attract extra bargain hunters; this assumption comes from the simulator, not from real stores, so the alerts_only and freshtrack results depend on it. forecast_orders does not.
- The ML model is trained once at go-live and not retrained during the replay (the live pipeline retrains daily): conservative.
- Suppliers still deliver full cases in every scenario.
- CO2e factors: Poore & Nemecek (2018), Science 360(6392):987-992, via Our World in Data (ghg-per-kg-poore). Lower factor used for mixed products; disposal emissions excluded: conservative.
- This is a simulation: the stores, customers and their behaviour are modelled, not real. The result shows what the method can achieve under these assumptions, not a measured saving.
