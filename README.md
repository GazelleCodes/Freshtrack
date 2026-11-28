# FreshTrack – Daily predictive food-waste monitoring

> **Status: design document. Nothing is built yet.** Every number below is a **target** we will measure,
> not a result. The "Results" section stays empty until our own code produces the figures.
> [![tests](https://img.shields.io/badge/tests-pending-lightgrey)](#) *(GitHub Actions badge goes here once CI runs)*
> Student group project, **5-day build**, prepared by Blessing. Proposal for the group: *FreshTrack project proposal* (Claude Doc + PDF).

FreshTrack connects sales, stock per batch, expiry dates (THT/TGT), promotions and weather forecasts. Every
morning it estimates **which batches will expire unsold** and tells each store manager what to do about it:
discount, donate, or order less. Staff always make the final decision; food-safety rules always win.

It is built as a **lakehouse**, so the same design grows from 4 pilot stores to hundreds, and from daily files to
streaming sales, without a redesign.

```
Data sources ─► Pandas ingestion ─► Data lake on Databricks ───────────────────────────► Power BI ─► Business decisions
(POS, ERP,      (file checks,        Bronze (raw) ─► Silver (cleaned) ─► Gold (business)   (dashboard)  (discount, donate,
 files, APIs)    weather API,          └──── Spark processing: read from lake, write back ──┘              order smarter)
                 upload)                                                     └─► E-mail alerts (SMTP) ─┘
                                      Apache Airflow orchestrates every step, every morning at 06:00
```

### Daily timeline
```
05:30  Store export lands in landing/dt=YYYY-MM-DD/ (_SUCCESS last)
06:00  Airflow DAG freshtrack_daily starts
       1. wait for export (cut-off 06:15)        2. fetch weather forecast (Open-Meteo, Pandas)
       3. file checks (Pandera)                   4. upload to Bronze (Databricks volume + Delta tables)
       5. Silver job (Spark: rules, types, dedupe, quarantine)
       6. Gold job (Spark: forecast, lot risk, ranked alerts, order advice, KPIs)
       7. send e-mail alerts (SMTP)               8. log run (pipeline_runs)
06:20  Alerts in managers' inboxes
07:00  Power BI dashboard current; managers act and record actions (alert_actions)
Any failure or late export ─► immediate e-mail to the data team; stores get a "data late" notice
```

---

## 1. About the data

Real supermarket data at **batch + expiry level is not public**. Datasets such as Kaggle's *Favorita* and *M5*
contain sales only, with no lots, expiry dates or waste. FreshTrack therefore ships with a **simulator**
(`data_generator/`) that writes exactly the files a real POS/ERP export would, for **4 Dutch stores**
(Amsterdam, Utrecht, Rotterdam, Eindhoven) **× 35 perishable products**.

| Period | Contents |
|---|---|
| **History** 2024-01-01 → go-live − 1 | Stores follow "old habits": rolling averages, rounding up to full cases, late markdowns. |
| **Go-live** | The daily pipeline starts. |
| **Future** go-live → 2027-06-30 | Simulated **twice from the same state and the same customer demand**: `no_action` (old habits) vs `freshtrack` (alerts acted on). |

What the simulator models:
- **Demand:** Dutch weekday patterns, seasonality, holidays (Koningsdag, Easter, Christmas closures), promotions,
  random noise, and **real Dutch weather history** per store city (Open-Meteo Historical Weather API).
- **Dates:** every product has a `date_type`:
  - **TGT** (*te gebruiken tot*, use-by): unsafe after the date; sell or donate **before** it, never after.
  - **THT** (*ten minste houdbaar tot*, best-before): quality may drop after the date; not a safety limit.
  - **NONE**: loose fruit and vegetables carry no date; expiry = `received_date + shelf_life_days` (flagged as estimated).
- **Shoppers:** most take the oldest pack, some the freshest (`customer_fifo_share`).
- **Waste:** unsold units past their date go to `waste_log` (discarded or donated, with reason).

**Honesty rule:** the simulator and the model are written by the same team, so the model could rediscover rules we
built in. Section 8 lists the tests that guard against this. `data/simulation_truth/` (true demand, lost sales) is
for evaluation only; a real store never sees it.

### Tables by layer

| Layer | Tables |
|---|---|
| Landing (files) | `sales_daily`, `inventory_snapshot`, `deliveries`, `waste_log`, `markdowns`, `promotions`, `weather_daily`, `calendar_nl`, `stores`, `products`, `alert_actions` + `weather_forecast` (fetched by the DAG) |
| **Bronze** (`freshtrack.bronze`) | One Delta table per file, stored as received, plus `_load_date`, `_source_file` |
| **Silver** (`freshtrack.silver`) | Typed, validated, deduplicated: `sales`, `inventory_lots`, `deliveries`, `waste`, `markdowns`, `promotions`, `weather_forecast`, `weather_actual`, `calendar`, `stores`, `products`, `alert_actions`; plus `quarantine` (rejected rows + rule broken) |
| **Gold** (`freshtrack.gold`) | `demand_forecast`, `fct_lot_risk`, `fct_alerts`, `fct_order_recommendations`, `fct_risk_outcomes`, `kpi_daily_store` (Power BI) |
| Ops | `pipeline_runs` |

Exact columns and rules: **Validation rulebook** tab in the *FreshTrack source data* doc.

---

## 2. Tool choices

| Layer | Choice | Why |
|---|---|---|
| Orchestration | **Apache Airflow 3** (Docker) | Daily schedule, sensors, retries, failure callbacks. Triggers Databricks jobs with `DatabricksRunNowOperator` (Airflow Databricks provider). |
| Ingestion | **Python + Pandas** | File checks, weather API, upload to Bronze. Small, simple, testable. |
| File validation | **Pandera** | Block-level rules (files present, columns, types) before anything enters Bronze. |
| Data lake | **Databricks** + **Delta Lake** + **Unity Catalog** | Bronze/Silver/Gold schemas in one catalog; ACID tables, time travel, lineage. |
| Processing | **Apache Spark (PySpark)** on Databricks jobs | Silver and Gold transformations; scales from 4 to hundreds of stores without code changes. |
| Forecast | **scikit-learn** (gradient boosting, Poisson loss) + **MLflow** | Accurate on tabular data, explainable; MLflow (built into Databricks) tracks every model and metric. Move to Spark MLlib only if data outgrows one machine. |
| Weather | **Open-Meteo** (free, no key) | Historical Forecast API for training, Forecast API for the daily run, Historical Weather API for the simulator. |
| Dashboard | **Power BI Desktop** → Databricks SQL warehouse | Reads the Gold layer through the native Databricks connector. |
| Alerts | **SMTP e-mail** (HTML, Gmail app password) | Runs as an Airflow task after the Gold job. `DRY_RUN=true` in tests writes `.eml` files. |
| Code + CI | **GitHub** + **GitHub Actions** | Unit tests (Pandas, Pandera, PySpark local mode) on every change. |

### Databricks Free Edition (pilot)
The pilot runs on **Databricks Free Edition**. Know its limits before building:
- Serverless compute only, with daily usage quotas; exceeding a quota pauses compute for the rest of the day.
- One SQL warehouse (2X-Small), max 5 concurrent job tasks, one active pipeline per pipeline type.
- Outbound internet is restricted to trusted domains → **weather is fetched by the Pandas step, outside Databricks.**
- No custom storage locations → files are uploaded into a **Unity Catalog volume** (`/Volumes/freshtrack/bronze/landing`).
- **Non-commercial use only** (fine for a student project), no SLA, inactive accounts may be deleted. A pilot with a
  real retailer needs a paid workspace (start with a Databricks free trial).
- Keep all setup (catalog, schemas, jobs) as code in `databricks/` so a workspace can be rebuilt quickly.

The Snowflake trial is no longer needed. If the group prefers Snowflake later, the Gold layer can be shared to it.

### E-mail (SMTP)
- Gmail: enable 2-Step Verification, create an **app password**, `smtp.gmail.com`, port 587 (STARTTLS).
- Credentials and the Databricks token live in `.env` / Airflow connections only. `.env` is in `.gitignore`.

---

## 3. Layers in detail

**Ingestion (Pandas, on the Airflow worker)**
1. Wait for `_SUCCESS` until **06:15**. Missed → data team e-mail + "data late" notice to stores; no stale alerts.
2. Fetch the 7-day weather forecast per store city from Open-Meteo → `weather_forecast.csv`.
3. **File checks (Block rules):** all 12 files present, headers and types as the rulebook says, dates match `dt`,
   no duplicate file. A failure stops the run.
4. Upload files unchanged to the Bronze volume.

**Bronze (raw)** – a Databricks job appends each file to its Delta table with `_load_date` and `_source_file`.
Nothing is edited or deleted, so any day can be replayed.

**Silver (cleaned)** – Spark applies the row rules from the rulebook: types, ranges, foreign keys, TGT/THT logic,
deduplication. Rows that break a rule go to `silver.quarantine` with the rule name; **Warn** rules are logged in
`pipeline_runs`. Loads are **idempotent**: rerunning a day replaces that day (Delta `MERGE`), never duplicates it.

**Gold (business-ready)** – Spark builds features, scores the forecast model (from MLflow), and computes:
- `demand_forecast`: per store × product × day, 1–7 days ahead.
- `fct_lot_risk`: expected surplus per batch (section 4).
- `fct_alerts`: max **10 per store per day**, ranked by € value at risk, TGT first.
- `fct_order_recommendations`, `kpi_daily_store`, `fct_risk_outcomes`.

**Serving** – an Airflow task reads `gold.fct_alerts` through the Databricks SQL connector and sends one HTML e-mail
per store by **06:20**. Power BI reads Gold through the SQL warehouse and is current by **07:00**.

---

## 4. How risk is calculated (`gold.fct_lot_risk`)

For each batch on hand, forecast demand from today until its expiry is allocated oldest-batch-first, adjusted for
shoppers who take the freshest pack:

`expected surplus = stock − expected sales before expiry`

| Risk | Rule (configurable in `config/risk.yml`) | Recommended action |
|---|---|---|
| HIGH | surplus ≥ 5 units **and** ≥ 25 % of the batch, ≤ 2 days left | Discount today; **TGT:** donate before the date or discard; **THT:** donate (also after the date if quality is fine) |
| MEDIUM | surplus ≥ 3 units **and** ≥ 10 %, ≤ 4 days left | 20 % off or move to the front |
| LOW | otherwise | none |

Donation only for products marked `donatable`. Order recommendations compare 28-day deliveries vs sales vs forecast.

---

## 5. Feedback loop

Every alert has an id. The manager records what was done (`alert_actions`: discounted / donated / reordered /
ignored, units, time). In the simulation this is generated; in a real store it would be a one-click link in the
e-mail or a Power BI form. It lets us tell a **wrong** alert from an **ignored** one, measure food rescued from real
actions, and tune thresholds on outcomes (`gold.fct_risk_outcomes`).

---

## 6. Growth path

| Today (pilot) | Next | At scale |
|---|---|---|
| 4 stores, daily CSV files | Real POS/ERP export via SFTP or Fivetran/Airbyte | Hundreds of stores |
| Pandas upload to a volume | Databricks Auto Loader picks up files automatically | Kafka streaming sales → Spark Structured Streaming into Bronze |
| Free Edition, serverless | Paid workspace, job clusters sized per layer | Separate dev / test / prod workspaces |
| scikit-learn model | Per-category models in MLflow | Spark MLlib or distributed training |
| E-mail + Power BI Desktop | Power BI Service, one-click action links | Mobile push, markdown-price optimisation |

---

## 7. What makes it stand out

| # | Feature | What we build | When |
|---|---|---|---|
| 1 | **Live replay demo** | `python -m ft_pipeline.cli replay --days 7` runs 7 simulated mornings in minutes; a live chart shows waste for `freshtrack` and `no_action` pulling apart | Day 5 |
| 2 | **Alerts that explain themselves** | Every row in `gold.fct_alerts` has a `why` text: "30 packs, about 12 will sell before Thursday, 18 at risk, €27" | Day 3 |
| 3 | **Impact in kg, € and CO₂** | `gold.kpi_impact`: waste avoided in kg and €, CO₂ from an emission factor taken from a published source (cited in `config/impact.yml`) | Day 5 |
| 4 | **Visible data quality** | Power BI tab on `silver.quarantine`: rejected rows per day and the rule each broke | Day 4 |
| 5 | **Real-world check** | 15-minute conversation with a supermarket employee or a food bank; quotes in `docs/interview.md` and the report | Days 1–3 |
| 6 | **Actions you can see** | Polished HTML alert e-mail (`ft_pipeline/templates/alert.html`) and a mock food-bank notification for donatable surplus (`foodbank.html`) | Day 3 |
| 7 | **Easy to hand over** | `python scripts/setup.py` (one command, works on Windows: install, `.env` from template, Databricks setup, Airflow up) and a passing-tests badge from GitHub Actions | Day 1, finished day 5 |

---

## 8. Evaluation plan (targets, not results)

| Question | Metric | Target | Priority |
|---|---|---|---|
| Is the forecast useful? | WAPE, 1–7 days ahead, vs naive last-7-days average | ≥ 10 % lower WAPE than naive | Must |
| Are HIGH alerts right? | Precision: share of HIGH lots that really ended in waste | ≥ 70 % | Must |
| Do alerts cover the waste? | Recall: share of wasted units covered by HIGH + MEDIUM | ≥ 75 % | Must |
| Does FreshTrack reduce waste? | Waste rate and € waste, `freshtrack` vs `no_action` | Lower, **without** more lost sales | Must |
| Does weather help? | WAPE with vs without weather-forecast features | Keep weather only if it lowers WAPE | Stretch |
| Is it robust? | Same comparison at `customer_fifo_share` 0.6 / 0.8 / 0.95 and 2 noise levels | Benefit holds in every setting | Stretch |

Rules: strict time split (train on past, test on future); train only on **archived weather forecasts**, never on
actual weather; the "old habits" baseline is a reasonable manager, not a strawman.

## 9. Results
*Empty until the pipeline has run. Filled from `gold.fct_risk_outcomes`, `gold.kpi_impact` and the evaluation notebook.*

## 10. Limitations
- Source data is simulated. Validate the model and `customer_fifo_share` against real exports before trusting savings.
- Sales are censored by stock-outs, so the forecast will slightly under-estimate demand.
- Real tills mostly scan 1D barcodes (product only, no batch or expiry). Batch-level sales become possible as stores
  adopt GS1 2D barcodes (Sunrise 2027) and store the extra data.
- At pilot size Spark is more than the data needs; it is chosen for growth, not for today's volume.
- Databricks Free Edition: quotas, no SLA, non-commercial only (section 2).
- 5 days is tight: the rule-based chain comes first, the forecast model second, stretch goals last.
- Recommendations are decision support. Staff decide; food-safety rules (TGT dates, cold chain) always win.

---

## 11. Build plan (5 days, half-day steps)

- [ ] Day 1 AM – Setup: GitHub repo, `python scripts/setup.py`, CI workflow + badge, Databricks workspace + catalog, Airflow in Docker, Power BI Desktop; book the interview
- [ ] Day 1 PM – Day 2 AM – Data generator (rulebook columns, THT/TGT, real weather) **and**, in parallel, ingestion + Bronze
- [ ] Day 2 PM – Silver: Spark rules, quarantine, idempotent loads
- [ ] Day 3 AM – Gold: rule-based risk, top-10 alerts with `why` lines, order advice
- [ ] Day 3 PM – Polished SMTP e-mail + food-bank notification + full Airflow DAG → **Gate 1: a scheduled run sends alerts to a test inbox**
- [ ] Day 3 AM – Day 4 AM (parallel) – Forecast model in MLflow, weather as a test
- [ ] Day 3 PM – Day 4 AM (parallel) – Power BI dashboard on Gold, incl. data-quality tab
- [ ] End of day 4 – **Gate 2: forecast ≥ 10 % lower WAPE than naive; dashboard live**
- [ ] Day 5 AM – Evaluation (FreshTrack vs no action) in kg, € and CO₂ → fill section 9
- [ ] Day 5 PM – Presentation with the live replay demo

Suggested roles: data engineer (ingestion + Airflow), data engineer (Databricks lakehouse), data scientist
(forecast + evaluation), BI and communication (Power BI, e-mail design, report). Combine roles in a smaller group.

## 12. Run it (planned)
```bash
python scripts/setup.py                    # one command: install, .env from template, Databricks setup, Airflow up
# or step by step:
pip install -r requirements.txt
cp .env.example .env                      # Databricks host + token, SMTP, FRESHTRACK_EMAIL_DRY_RUN=true
python data_generator/generate_data.py --out data
python -m ft_pipeline.cli setup-databricks           # catalog, schemas, volume, jobs (from databricks/)
python -m ft_pipeline.cli backfill --through <go-live - 1>
docker compose -f docker/docker-compose.yml up --build   # Airflow at http://localhost:8080, enable freshtrack_daily
python -m ft_pipeline.cli replay --days 7                 # live demo: 7 mornings, waste chart
```

## Project layout (planned)
```
data_generator/   simulator (config.py = all assumptions)         data/            generated landing files + truth
ft_pipeline/      ingestion: file checks (Pandera), weather, upload, e-mail, CLI
databricks/       jobs/ (bronze, silver, gold notebooks as .py), setup SQL (catalog, schemas, volume), job definitions
models/           forecast training + MLflow registration          config/          risk.yml, stores, thresholds
airflow/dags/     freshtrack_daily.py                              docker/          Airflow compose + Dockerfile
powerbi/          guide + DAX measures                             tests/           unit + PySpark local tests
.github/          CI workflow                                      docs/            architecture diagram, sample e-mail, evaluation report
```
