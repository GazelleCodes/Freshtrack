"""Copy the notebooks from this repo to Databricks and create (or update) the job Airflow runs.

    python scripts/deploy_databricks.py

Run it again whenever you change a notebook in databricks/jobs/: the repo is the source of truth.
The notebooks go to /Users/<you>/freshtrack_jobs/ (the copies you imported by hand are not touched).
"""
import base64
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from databricks.sdk.service import jobs, workspace  # noqa: E402

from ft_pipeline import dbx  # noqa: E402
from ft_pipeline.daily import JOB_NAME  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
# The daily job: these tasks run in this order
STEPS = [("bronze", "bronze_load"), ("silver", "silver_build"), ("forecast", "forecast_ml"),
         ("gold", "gold_build"), ("accuracy", "alert_accuracy")]
# Copied to Databricks too, but run by hand (not part of the daily job)
EXTRA_NOTEBOOKS = ["backfill_gold"]


def main() -> None:
    w = dbx.client()
    folder = f"/Users/{w.current_user.me().user_name}/freshtrack_jobs"
    w.workspace.mkdirs(folder)
    for name in [n for _, n in STEPS] + EXTRA_NOTEBOOKS:
        source = (ROOT / "databricks" / "jobs" / f"{name}.py").read_bytes()
        w.workspace.import_(path=f"{folder}/{name}", content=base64.b64encode(source).decode(),
                            format=workspace.ImportFormat.SOURCE, language=workspace.Language.PYTHON,
                            overwrite=True)
        print(f"  notebook  {folder}/{name}")
    # The forecast notebook imports the model code from a plain file next to it (same file as in the repo)
    w.workspace.upload(f"{folder}/ft_forecast.py", (ROOT / "ft_pipeline" / "forecast.py").read_bytes(),
                       format=workspace.ImportFormat.AUTO, overwrite=True)
    print(f"  file      {folder}/ft_forecast.py")

    tasks, previous = [], None
    for key, name in STEPS:
        tasks.append(jobs.Task(task_key=key,
                               notebook_task=jobs.NotebookTask(notebook_path=f"{folder}/{name}"),
                               depends_on=[jobs.TaskDependency(task_key=previous)] if previous else None))
        previous = key
    settings = dict(
        name=JOB_NAME,
        tasks=tasks,
        max_concurrent_runs=1,
        parameters=[jobs.JobParameterDefinition(name="catalog", default=dbx.catalog()),
                    jobs.JobParameterDefinition(name="folder", default="backfill"),
                    jobs.JobParameterDefinition(name="run_date", default=""),
                    jobs.JobParameterDefinition(name="backtest", default="false")],
    )
    existing = [j.job_id for j in w.jobs.list(name=JOB_NAME)]
    if existing:
        job_id = existing[0]
        w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**settings))
        print(f"  job       {JOB_NAME} updated (id {job_id})")
    else:
        job_id = w.jobs.create(**settings).job_id
        print(f"  job       {JOB_NAME} created (id {job_id})")
    print(f"\nOpen it: {os.environ['DATABRICKS_HOST'].rstrip('/')}/jobs/{job_id}")


if __name__ == "__main__":
    main()