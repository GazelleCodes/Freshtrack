"""The four daily steps that Airflow runs, written as plain Python.

Airflow cannot run on Windows, but this file can, so every step is tested on your laptop
with pytest. The DAG (airflow/dags/freshtrack_daily.py) only calls these functions.

    1. export_ready        has the store's nightly export arrived? (_SUCCESS file)
    2. validate_and_upload check the files (step 3 rulebook), upload them if nothing is BLOCKED
    3. run_lakehouse       run the Databricks job: Bronze -> Silver -> Gold for that date
    4. send_alerts         e-mail the alerts and the food-bank notice (step 7a)
"""
from datetime import date, timedelta

from ft_pipeline import dbx
from ft_pipeline.validate import LANDING

JOB_NAME = "freshtrack_daily_lakehouse"


class Blocked(Exception):
    """The nightly export broke a BLOCK rule, so it must not be loaded."""


def export_folder(run_date: date):
    return LANDING / f"dt={run_date}"


def export_ready(run_date: date) -> bool:
    """The export is complete only when its _SUCCESS file exists (it is written last)."""
    return (export_folder(run_date) / "_SUCCESS").exists()


def validate_and_upload(run_date: date, w=None) -> None:
    from ft_pipeline.upload import check_and_upload
    if not check_and_upload(export_folder(run_date), f"dt={run_date}", run_date, w):
        raise Blocked(f"dt={run_date} was BLOCKED by validation; nothing was uploaded")


def find_job_id(w, name: str = JOB_NAME) -> int:
    matches = [j.job_id for j in w.jobs.list(name=name)]
    if not matches:
        raise RuntimeError(f"Databricks job '{name}' not found. Run: python scripts/deploy_databricks.py")
    return matches[0]


def run_lakehouse(run_date: date, w=None, timeout: timedelta = timedelta(minutes=45)) -> str:
    """Run Bronze -> Silver -> Gold on Databricks for one date and wait. Fails unless the run succeeds."""
    w = w or dbx.client()
    job_id = find_job_id(w)
    params = {"catalog": dbx.catalog(), "folder": f"dt={run_date}", "run_date": str(run_date)}
    print(f"Starting Databricks job {JOB_NAME} ({job_id}) with {params}")
    run = w.jobs.run_now(job_id, job_parameters=params).result(timeout=timeout)
    result = run.state.result_state if run.state else None
    state = result.value if result else "UNKNOWN"
    print(f"Databricks run finished: {state}  {run.run_page_url}")
    if state != "SUCCESS":
        raise RuntimeError(f"Lakehouse job ended with {state}. Open the run to see which notebook failed: {run.run_page_url}")
    return run.run_page_url


def send_alerts(run_date: date) -> None:
    """Send for real unless FRESHTRACK_EMAIL_DRY_RUN=true (then .eml files go to outbox/)."""
    from ft_pipeline import alerts
    alerts.main(run_date, send=True)

def publish_to_app(run_date: date) -> None:
    """Put this morning's alerts in the store-manager app (docs/app/alerts.json on GitHub)."""
    from ft_pipeline import app_publish
    app_publish.main(run_date) 