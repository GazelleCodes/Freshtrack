"""FreshTrack daily pipeline: every morning at 06:00, Amsterdam time.

    wait_for_export -> validate_and_upload -> run_lakehouse -> send_alerts     (managers + food bank)
                                                            -> publish_to_app  (store-manager app)

The real work lives in ft_pipeline/daily.py (tested with pytest on Windows).
To run it for another day: Trigger -> fill in run_date, e.g. 2026-12-01.
"""
from datetime import date, timedelta

import pendulum
from airflow.sdk import CronTriggerTimetable, Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

TZ = "Europe/Amsterdam"


@dag(
    dag_id="freshtrack_daily",
    description="Morning food-waste alerts: export -> checks -> lakehouse -> e-mail + app",
    schedule=CronTriggerTimetable("0 6 * * *", timezone=TZ),
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=3)},
    params={"run_date": Param("", type="string",
                              description="Leave empty for today. Or a date like 2026-12-01 to (re)run that day.")},
    tags=["freshtrack"],
)
def freshtrack_daily():

    @task
    def pick_run_date() -> str:
        ctx = get_current_context()
        chosen = (ctx["params"].get("run_date") or "").strip()
        run_date = date.fromisoformat(chosen) if chosen else \
            pendulum.instance(ctx["dag_run"].run_after).in_timezone(TZ).date()
        print(f"run_date = {run_date}")
        return str(run_date)

    @task.sensor(poke_interval=60, timeout=15 * 60, mode="reschedule", retries=0)
    def wait_for_export(run_date: str) -> bool:
        """Cut-off: if the store export is not complete within 15 minutes, the run fails."""
        from ft_pipeline import daily
        return daily.export_ready(date.fromisoformat(run_date))

    @task
    def validate_and_upload(run_date: str) -> None:
        from ft_pipeline import daily
        try:
            daily.validate_and_upload(date.fromisoformat(run_date))
        except daily.Blocked as e:
            raise AirflowFailException(str(e))      # bad data: fail at once, no retry

    @task(execution_timeout=timedelta(minutes=50))
    def run_lakehouse(run_date: str) -> str:
        from ft_pipeline import daily
        return daily.run_lakehouse(date.fromisoformat(run_date))

    @task
    def send_alerts(run_date: str) -> None:
        from ft_pipeline import daily
        daily.send_alerts(date.fromisoformat(run_date))

    @task
    def publish_to_app(run_date: str) -> None:
        from ft_pipeline import daily
        daily.publish_to_app(date.fromisoformat(run_date))

    run_date = pick_run_date()
    lakehouse = run_lakehouse(run_date)
    wait_for_export(run_date) >> validate_and_upload(run_date) >> lakehouse
    lakehouse >> [send_alerts(run_date), publish_to_app(run_date)]


freshtrack_daily()