# FreshTrack impact replay

Period: 2026-12-01 to 2027-06-30 (4 stores, 35 products). Same customer demand in every scenario; 3 random seed(s): [42, 43, 44].

| Scenario | Waste rate | Discarded kg | Discarded EUR | Donated kg | CO2e discarded (t) | Lost sales | Gross margin EUR |
|---|---|---|---|---|---|---|---|
| old_habits | 5.67% | 12,401 | 39,692 | 0 | 63.1 | 1.35% | 643,365 |
| forecast_orders | 4.42% | 9,073 | 22,753 | 0 | 37.7 | 1.34% | 652,157 |
| alerts_only | 3.49% | 7,376 | 25,201 | 5,226 | 27.8 | 1.37% | 632,640 |
| freshtrack | 2.09% | 4,505 | 11,728 | 3,681 | 15.3 | 1.38% | 647,783 |

## FreshTrack vs old habits
- Discarded food (thrown away): 12,401 kg -> 4,505 kg (-64%), worth EUR 27,964 at cost price.
- That drop has two parts:
  - Unsold food (discarded + donated): 12,401 kg -> 8,186 kg (-34%): food that was sold (earlier discounts) or never ordered (forecast).
  - Food rescued: 3,681 kg given to the food bank instead of the bin (assumes the food bank collects 60% of what is offered).
- Worst case, if the food bank collected nothing: discarded would be about 8,186 kg (-34% vs old habits).
- CO2e of discarded food: 63.1 t -> 15.3 t (plus 16.8 t embedded in donated food that is eaten instead of thrown away).
- Lost sales (empty shelf): 1.35% -> 1.38%.
- Gross margin (revenue minus cost of goods delivered): EUR +4,418.

## Which part does what
- forecast_orders shows the effect of ordering with the ML forecast alone.
- alerts_only shows the effect of acting on the alerts alone (earlier discounts, donations).
- freshtrack combines both.

## Thrown away per category (kg) and empty shelves

| Category | old_habits | forecast_orders | alerts_only | freshtrack | Safety margin z |
|---|---|---|---|---|---|
| bakery | 5,360 kg (0.65% empty) | 4,917 kg (1.59% empty) | 2,422 kg (0.77% empty) | 1,828 kg (1.60% empty) | 1.5 |
| dairy | 655 kg (1.63% empty) | 826 kg (0.33% empty) | 301 kg (1.62% empty) | 376 kg (0.35% empty) | 3.5 |
| fruit | 1,291 kg (1.69% empty) | 837 kg (2.29% empty) | 1,043 kg (1.67% empty) | 704 kg (2.27% empty) | 1.5 |
| meat_fish | 1,891 kg (1.29% empty) | 1,073 kg (1.06% empty) | 726 kg (1.26% empty) | 404 kg (1.20% empty) | 1.5 |
| ready_meals | 2,172 kg (1.42% empty) | 399 kg (3.68% empty) | 2,042 kg (1.54% empty) | 366 kg (3.78% empty) | 0.5 |
| vegetables | 1,033 kg (1.29% empty) | 1,021 kg (0.68% empty) | 842 kg (1.30% empty) | 826 kg (0.70% empty) | 2.5 |

## Spread over seeds (min to max)
- old_habits: waste 5.62-5.75%, lost sales 1.34-1.36%
- forecast_orders: waste 4.39-4.44%, lost sales 1.33-1.36%
- alerts_only: waste 3.43-3.61%, lost sales 1.35-1.40%
- freshtrack: waste 2.08-2.10%, lost sales 1.37-1.39%

## Assumptions (change them in config/impact.yml and run again)
- Safety margin rule 'total': each category its own z, chosen together: the combination with the fewest kg thrown away while empty shelves for all categories together are no worse than the old habits. Chosen on Sep-Nov 2026 with a model trained up to 1 Sep 2026 (calibration_by_category.csv). Margins used: bakery 1.5, dairy 3.5, fruit 1.5, meat_fish 1.5, ready_meals 0.5, vegetables 2.5.
- The food bank collects 60% of offered donatable leftovers; use-by food only on its last day, before closing.
- FreshTrack discounts at-risk lots 50% one day before expiry (old habit: 35% on the last day). In the simulator, discounted packs attract extra bargain hunters; this assumption comes from the simulator, not from real stores, so the alerts_only and freshtrack results depend on it. forecast_orders does not.
- The ML model is trained once at go-live and not retrained during the replay (the live pipeline retrains daily): conservative.
- Suppliers still deliver full cases in every scenario.
- CO2e factors: Poore & Nemecek (2018), Science 360(6392):987-992, via Our World in Data (ghg-per-kg-poore). Lower factor used for mixed products; disposal emissions excluded: conservative.
- This is a simulation: the stores, customers and their behaviour are modelled, not real. The result shows what the method can achieve under these assumptions, not a measured saving.
