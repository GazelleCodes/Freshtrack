# FreshTrack – live demo script (about 5 minutes)

Use this after the slides, or jump to it from the agenda. Every step has a backup in case something is slow.

## Before the audience arrives (10 minutes earlier)

- [ ] Laptop plugged in, Wi-Fi on, notifications off (Focus assist).
- [ ] `docker compose start`, then http://localhost:8080 shows `freshtrack_daily` with the toggle **on**.
- [ ] Databricks open in a browser tab: **Jobs & Pipelines → freshtrack_daily_lakehouse → Runs**.
- [ ] Your inbox open on this morning's FreshTrack e-mail (from the 06:00 run).
- [ ] Power BI Desktop open on the **This morning** page, refreshed.
- [ ] `docs/impact_report.md` open in VS Code (Ctrl+Shift+V shows it nicely formatted).
- [ ] Close Chrome tabs you don't need: Docker + Power BI need memory.

## The demo

| # | Show | Say (in your own words) | Backup |
|---|---|---|---|
| 1 | **Airflow**, Grid view | "This ran at 06:00 on its own. Five steps: wait for the store export, check and upload it, run the lakehouse, send the e-mails. Green means done." Click `wait_for_export` → Logs. Point at the red run from 30 Nov: "No export for that day, so it stopped at the cut-off and sent nothing wrong." | Slide 8 screenshot |
| 2 | **Databricks**, latest job run | "The heavy lifting runs here: Bronze keeps the raw files, Silver cleans them, the forecast predicts 14 days, Gold produces the alerts." Click the run to show the 4 green tasks and how long each took. | Slide 7 |
| 3 | **Inbox**, the store e-mail | "This is what a manager reads at 06:10. Each line says why, in plain words, and one action. Use-by food is never sold or donated after its date." Open the food-bank notice too. | Slide 9 (real e-mail) |
| 4 | **Power BI**, This morning → Waste | Select another store in the slicer: "Each store sees its own top 10." Then Waste: "Bakery is 44% of the kilos, but sandwiches and minced beef cost the most, so we rank by euros and use-by date." | Slides 11 |
| 5 | **Power BI**, Data quality (or `silver.quarantine`) | "On 2 December I planted four mistakes in the export. All four were flagged, and the alerts still went out on time." | Slide 6 |
| 6 | **Impact report** | "Same customers, replayed with and without FreshTrack: 56% less food thrown away, 4.2 tonnes donated, no extra empty shelves. And this is what depends on assumptions." Scroll to *Assumptions*. | Slide 13 |

## If they ask…

- **"Is this real data?"** – The stores are simulated because real store data is not available to students;
  the weather is real, and the files have the columns of real POS/ERP exports. The pipeline would not change.
- **"Why not use the weather?"** – I tested it: about 1% better for the next 3 days. Not worth a weather feed.
- **"How do you know the impact is not luck?"** – Same customers in every scenario, same random numbers per store
  and product, three seeds, the model never saw the test months, and the safety margin was chosen on other months.
- **"What if the export is late or broken?"** – Late: the run waits until 06:15, then fails and nothing wrong is sent.
  Broken file: BLOCK, nothing is loaded. Odd rows: flagged, not hidden.
- **"What would you do next?"** – Pilot with one real store, a safety margin per category (bread), Airflow in the
  cloud, and learning from what staff actually did with each alert.

## Run something live (optional, about 3 minutes)

In Airflow: **Trigger** → `run_date = 2026-12-03` → watch the tasks turn green while you talk through step 2.
The e-mails arrive in your inbox a few minutes later. Only do this if the 06:00 run of that day already worked.