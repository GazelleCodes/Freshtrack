"""Checks on the daily steps Airflow runs (no Airflow, no Databricks needed)."""
from datetime import date
from types import SimpleNamespace

import pytest

from ft_pipeline import daily

RUN = date(2026, 12, 1)


def test_export_ready_needs_success_file(tmp_path, monkeypatch):
    monkeypatch.setattr(daily, "LANDING", tmp_path)
    folder = tmp_path / f"dt={RUN}"
    folder.mkdir()
    (folder / "sales.csv").write_text("x")
    assert not daily.export_ready(RUN)          # files arriving, export not finished
    (folder / "_SUCCESS").write_text("")
    assert daily.export_ready(RUN)


def test_blocked_export_stops_the_run(monkeypatch):
    import ft_pipeline.upload as upload
    monkeypatch.setattr(upload, "check_and_upload", lambda *a, **k: False)
    with pytest.raises(daily.Blocked):
        daily.validate_and_upload(RUN, w=object())


class FakeJobs:
    def __init__(self, result_state, job_ids=(42,)):
        self.result_state, self.job_ids, self.params = result_state, job_ids, None

    def list(self, name):
        return [SimpleNamespace(job_id=i) for i in self.job_ids]

    def run_now(self, job_id, job_parameters):
        self.params = job_parameters
        run = SimpleNamespace(state=SimpleNamespace(result_state=SimpleNamespace(value=self.result_state)),
                              run_page_url="https://example/run/1")
        return SimpleNamespace(result=lambda timeout: run)


def test_lakehouse_passes_the_date_to_databricks():
    w = SimpleNamespace(jobs=FakeJobs("SUCCESS"))
    daily.run_lakehouse(RUN, w=w)
    assert w.jobs.params["folder"] == "dt=2026-12-01"
    assert w.jobs.params["run_date"] == "2026-12-01"


def test_failed_databricks_run_fails_the_task():
    with pytest.raises(RuntimeError, match="FAILED"):
        daily.run_lakehouse(RUN, w=SimpleNamespace(jobs=FakeJobs("FAILED")))


def test_missing_job_gives_a_clear_message():
    with pytest.raises(RuntimeError, match="deploy_databricks"):
        daily.run_lakehouse(RUN, w=SimpleNamespace(jobs=FakeJobs("SUCCESS", job_ids=())))