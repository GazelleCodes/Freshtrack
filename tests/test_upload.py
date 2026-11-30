"""Checks on the upload logic, with a fake Databricks client (no internet needed)."""
import shutil
from datetime import date

import pandas as pd
import pytest

from data_generator import config
from ft_pipeline import upload, validate

SOURCE = config.DATA_DIR / "landing"
DT = date(2026, 12, 2)
pytestmark = pytest.mark.skipif(not (SOURCE / f"dt={DT}").exists(),
                                reason="run data_generator.generate_data first")


class FakeFiles:
    def __init__(self):
        self.uploaded = []

    def upload(self, file_path, contents, overwrite=None):
        self.uploaded.append(file_path)


class FakeClient:
    def __init__(self):
        self.files = FakeFiles()


@pytest.fixture
def folder(tmp_path, monkeypatch):
    for d in ("2026-12-01", "2026-12-02"):
        shutil.copytree(SOURCE / f"dt={d}", tmp_path / f"dt={d}")
    monkeypatch.setattr(validate, "LANDING", tmp_path)
    return tmp_path / f"dt={DT}"


def test_uploads_all_files_and_success_last(folder):
    fake = FakeClient()
    assert upload.check_and_upload(folder, f"dt={DT}", DT, fake)
    names = [p.rsplit("/", 1)[1] for p in fake.files.uploaded]
    assert len(names) == 12 and names[-1] == "_SUCCESS"
    assert all(p.startswith("/Volumes/") and f"/landing/dt={DT}/" in p for p in fake.files.uploaded)


def test_blocked_folder_is_not_uploaded(folder):
    path = folder / "sales_daily.csv"
    df = pd.read_csv(path)
    df.loc[0, "units_sold"] = -1
    df.to_csv(path, index=False)
    fake = FakeClient()
    assert not upload.check_and_upload(folder, f"dt={DT}", DT, fake)
    assert fake.files.uploaded == []