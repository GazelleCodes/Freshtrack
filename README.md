# FreshTrack – predicting food waste before it happens

![tests](https://github.com/GazelleCodes/Freshtrack/actions/workflows/ci.yml/badge.svg)

Every morning at 06:00, FreshTrack reads a supermarket's sales, stock per batch and expiry dates, predicts
**which batches will expire unsold**, and e-mails each store manager a short list of what to do about it:
discount earlier, donate, or order less next time. Staff always make the final decision; food-safety rules
always win.

> Food waste is not only a food problem. It is also a data problem.

Student data-engineering project, built solo by **Blessing** (December 2026).
The stores and their data are **simulated** (see [About the data](#about-the-data)); everything else, from the
file checks to the e-mail in the inbox, runs for real.

---

## Results

| What | Result | Evidence |
|---|---|---|
| Runs on its own | First scheduled run on 1 Dec 2026, 06:00, delivered every store e-mail and the food-bank notice with nobody touching it | Airflow run history |
| Stops bad data | 4 realistic errors planted in the 2 Dec export (price €0.15, 48.5 °C, delivery not in whole cases, unknown waste reason): all 4 flagged as WARN, run still on time | `silver.quarantine`, Power BI data-quality page |
| Better forecast | Error (WAPE) **36.4% → 32.1%** on 6 months the model never saw; better in all 6 categories. Weather adds only ~1% for days 1-3, so the live model does not use it | `gold.forecast_backtest`, MLflow `freshtrack_forecast` |
| Checks its own alerts | Every morning, each earlier prediction is compared with what really happened to that batch (packs predicted vs packs actually expired, per risk level) | `gold.alert_accuracy`, `gold.alert_coverage` |
| Less waste | In a fair replay of Dec 2026 – Jun 2027 with the same customers (3 seeds): food thrown away **−64%** (12.4 t → 4.5 t), unsold food **−34%** even without any donations, **3.7 t** donated, CO2e of wasted food **−76%**, empty shelves about the same (1.35% → 1.38%), gross margin **+€4,418** | [`docs/impact_report.md`](docs/impact_report.md) |
| Tested | 59 automated tests (`pytest`). On GitHub the robot generates its own data first, so **every** test runs on every push; a skipped test fails the build | `tests/`, `.github/workflows/ci.yml` |

### Forecast quality (test period June – November 2026)

| Category | Old rule (same weekday, 4-week average) | Machine learning |
|---|---|---|
| Bakery | 29.4% | 26.4% |
| Dairy | 37.0% | 33.1% |
| Fruit | 37.9% | 32.6% |
| Meat and fish | 38.7% | 34.0% |
| Ready meals | 39.0% | 35.1% |
| Vegetables | 36.9% | 32.8% |
| **All** | **36.4%** | **32.1%** |

The simulator's own "true expected demand" scores 33.6% on the same test, so the model is close to the
day-to-day randomness that no forecast can remove.

### Impact replay (1 Dec 2026 – 30 Jun 2027, 4 stores, 35 products, average of 3 seeds)

| Scenario | Waste rate | Thrown away (kg) | Thrown away (EUR) | Donated (kg) | CO2e thrown away (t) | Empty shelves | Gross margin (EUR) |
|---|---|---|---|---|---|---|---|
| Old habits | 5.67% | 12,401 | 39,692 | 0 | 63.1 | 1.35% | 643,365 |
| Forecast orders only | 4.42% | 9,073 | 22,753 | 0 | 37.7 | 1.34% | 652,157 |
| Alerts only | 3.49% | 7,376 | 25,201 | 5,226 | 27.8 | 1.37% | 632,640 |
| **FreshTrack** | **2.09%** | **4,505** | **11,728** | **3,681** | **15.3** | **1.38%** | **647,783** |

FreshTrack vs old habits: **−64%** food thrown away (−7,896 kg, worth €27,964 at cost price), **3.7 t** donated to
the food bank, CO2e of wasted food **63.1 t → 15.3 t (−76%)**, empty shelves about the same, and a higher gross
margin (+€4,418).

How to read it honestly:
- **−34% is the assumption-light part:** unsold food (thrown away + donated) falls from 12,401 kg to 8,186 kg,
  because more is sold (earlier discounts) or never ordered (forecast). If the food bank collected nothing, this is
  what would remain.
- The rest of the −64% is food **donated instead of binned**, assuming the food bank collects 60% of what is offered.
- Discounted packs attracting extra shoppers is a rule of the simulator, not a measurement. "Forecast orders only"
  does not depend on it, and alone already cuts food thrown away by 27%.
- **Luck plays almost no role:** across the 3 seeds the waste rate ranges 5.62–5.75% for old habits and
  2.08–2.10% for FreshTrack, and the same seed gives the same result on any machine.

### How the safety margin is chosen (and the experiment behind it)

FreshTrack orders the forecast plus a safety margin (z × the normal day-to-day swing in demand). Three rules
were tested, each chosen only on Sep–Nov 2026, never on the months that are reported:

| Rule | Thrown away | Unsold (no donations) | Empty shelves | Bread, forecast orders only |
|---|---|---|---|---|
| One margin for every product | −56% | −22% | 1.13% | more waste than the old habit |
| Per category, each no more empty shelves than before | −53% | −14% | 0.87% | more waste than the old habit |
| **Per category, balanced: fewest kg with the same empty shelves overall** | **−64%** | **−34%** | **1.38%** | **less waste than the old habit** |

The strict rule failed because the old habit keeps bread almost never sold out (0.3%) by throwing away 14% of
it; copying that service level copies the waste. The balanced rule lets categories trade: margins used are
bakery 1.5, dairy 3.5, fruit 1.5, meat and fish 1.5, ready meals 0.5, vegetables 2.5
([`evaluation/margins.py`](evaluation/margins.py)).

---

## How it works

![Architecture](docs/architecture.png)

```
Store export (CSV, nightly)
   │  06:00  Airflow DAG freshtrack_daily (Docker)
   ▼
wait_for_export ──► validate_and_upload ──► run_lakehouse ──────────────────────────────────────► send_alerts
(_SUCCESS, cut-off   (Pandera rulebook:       Databricks job freshtrack_daily_lakehouse             (HTML e-mail per store
 06:15)               BLOCK = stop)            bronze ─► silver ─► forecast ─► gold ─► accuracy       + food-bank notice)
                                                                                 │
                                                                                 ▼
                                                                         Power BI dashboard
```

| Layer | What happens | Where |
|---|---|---|
| Landing | Nightly export per day in `data/landing/dt=YYYY-MM-DD/`, `_SUCCESS` written last | `data_generator/generate_data.py` |
| File checks | Columns, types, dates, keys, duplicates. A **BLOCK** stops the run before anything is loaded | `ft_pipeline/rulebook.py`, `validate.py` |
| Bronze | Every file stored as text with its batch label. A reload replaces that batch in **one transaction** (Delta `replaceWhere`): never doubled, never half-loaded | `databricks/jobs/bronze_load.py` |
| Silver | Types, rules (**REJECT** rows go to quarantine, **WARN** rows are kept and flagged), latest version of each record, load history | `databricks/jobs/silver_build.py` |
| Forecast | Gradient-boosted trees (scikit-learn), 14 days ahead per store and product; optional backtest logged to MLflow | `ft_pipeline/forecast.py`, `databricks/jobs/forecast_ml.py` |
| Gold | Risk per batch (FIFO), top-10 alerts per store with a plain-language "why", order advice, KPIs. **Keeps every morning** (each run replaces only its own `run_date`) | `databricks/jobs/gold_build.py` |
| Accuracy | Compares each prediction with what really expired: share of HIGH alerts that came true, bias, share of real waste that was flagged | `databricks/jobs/alert_accuracy.py` |
| Alerts | One HTML e-mail per store, plus a food-bank notice for donatable surplus that expires today | `ft_pipeline/alerts.py` |
| Orchestration | Airflow 3 in Docker, 06:00 Europe/Amsterdam; the steps themselves are plain Python, tested on Windows | `airflow/dags/freshtrack_daily.py`, `ft_pipeline/daily.py` |
| Dashboard | Power BI on views in the Gold schema: this morning, waste, forecast quality, data quality | `databricks/powerbi_views.sql`, `powerbi/FreshTrack.pbix` |
| Impact test | The store simulator replayed with and without FreshTrack | `evaluation/replay.py`, `evaluation/margins.py`, `scripts/run_impact_replay.py` |

---

## Repository map

```
.github/workflows/    CI: makes test data, runs every test on every push
airflow/              Dockerfile, requirements and the DAG
config/               products, stores, risk thresholds, impact assumptions and CO2e factors
data_generator/       simulated Dutch stores: calendar, real weather, demand, shop floor, exports
databricks/           setup SQL, the job notebooks, the Gold backfill notebook, Power BI views
docs/                 impact report, demo script, architecture picture
evaluation/           the impact replay (FreshTrack as a store policy) and how safety margins are chosen
ft_pipeline/          validate, upload, daily steps, forecast, alerts, Databricks helpers
powerbi/              the Power BI dashboard
scripts/              deploy to Databricks, plant data-quality issues, run the impact replay, CI weather
tests/                pytest suite
docker-compose.yml    Airflow + Postgres
```

---

## Run it yourself (Windows, Command Prompt)

Prerequisites are in [`SETUP.md`](SETUP.md): Python 3.12, Git, Docker Desktop, a Databricks Free Edition
workspace, a Gmail account with an app password, Power BI Desktop.

**1. Install and test**
```bat
cd C:\freshtrack
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env
pytest -q
```
Fill in `.env` (never commit it). PySpark is not installed locally: all Spark code runs on Databricks.

**2. Generate the data** (real weather from Open-Meteo, simulated stores, 60 nightly exports)
```bat
python -m data_generator.weather
python -m data_generator.generate_data --daily-days 60
```

**3. Databricks**: run `databricks/setup.sql` once in the SQL editor, then
```bat
python -m ft_pipeline.dbx
python -m ft_pipeline.upload --backfill
python scripts/deploy_databricks.py
```
Run the job `freshtrack_daily_lakehouse` once with `folder = backfill`, then run
`databricks/powerbi_views.sql` in the SQL editor. To fill Gold history for earlier mornings, upload those
nightly folders and run the notebook `backfill_gold`.

**4. Alerts** (dry run writes `.eml` files to `outbox/`)
```bat
python -m ft_pipeline.alerts
```

**5. Airflow**
```bat
docker compose up -d --build
```
Open http://localhost:8080, switch on `freshtrack_daily`, trigger it with `run_date = 2026-12-01`.
Set `FRESHTRACK_EMAIL_DRY_RUN=false` in `.env` and `docker compose up -d --force-recreate airflow` to send for real.

**6. Impact replay**
```bat
python scripts/run_impact_replay.py --quick --workers 2
python scripts/run_impact_replay.py --margins-only
```
Writes `data/evaluation/impact_report.md`. Without `--quick` it runs 3 seeds; `--reuse-calibration` skips the
calibration once it has been run.

---

## About the data

Real store data is not available for a student project, so `data_generator/` simulates four Dutch supermarkets
(Amsterdam, Utrecht, Rotterdam, Eindhoven) with 35 fresh products from January 2024 to June 2027:
Dutch holidays and closed days, **real historical weather** (Open-Meteo), promotions, batches with use-by (TGT)
and best-before (THT) dates, deliveries in whole cases, customers who mostly take the oldest pack, and the
stores' "old habit" of ordering last week's sales plus 20%. The exports have the columns of a real POS/ERP
export, so the pipeline would not change for a real store.

---

## Limitations

- **Simulation.** Stores and customers are modelled, not measured. The impact shows what the method can do under
  stated assumptions, not a proven saving.
- **Two assumptions drive part of the impact:** extra shoppers for discounted packs (simulator rule) and a food
  bank that collects 60% of what is offered. Both are printed in the report and set in `config/impact.yml`.
- **Empty shelves move between categories.** Overall they stay at the old level, but ready meals run out about
  2.5× as often (1.4% → 3.8%) and bread more often (0.7% → 1.6%), while dairy runs out much less. A real store may
  want a limit per category; that is a business choice.
- **Calibration months have no holidays.** The margins are chosen on Sep–Nov, while the replay covers Christmas,
  New Year and Easter.
- **Alert accuracy is measured without staff acting.** In the simulation nobody follows the alerts, which makes it
  a clean test of the prediction. In a real store a successful discount changes the outcome, so the actions must be
  recorded too.
- **Airflow runs on a laptop.** If it is asleep at 06:00, that day's run is skipped (`catchup=False`).
- The generated nightly exports run until 31 Jan 2027; after that the DAG correctly fails at the 06:15 cut-off.

## Next steps

A store-manager app to act on alerts and record what was done (closing the feedback loop) · a pilot with one
real store's exports · an empty-shelf limit per category · Airflow in the cloud.

---

## Tools and sources

Python 3.12, pandas, Pandera, scikit-learn, MLflow · Databricks Free Edition (Spark, Delta, Unity Catalog,
serverless jobs) · Apache Airflow 3 in Docker · Power BI · Gmail SMTP · GitHub Actions.

- Weather: [Open-Meteo](https://open-meteo.com/) historical weather API.
- CO2e per kg of food: Poore, J. & Nemecek, T. (2018), *Science* 360(6392), 987-992, via
  [Our World in Data](https://ourworldindata.org/grapher/ghg-per-kg-poore).