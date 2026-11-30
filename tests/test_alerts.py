"""Checks on the alert e-mails, with sample alerts (no Databricks, no sending)."""
from datetime import date
from email import message_from_bytes

import pandas as pd
import pytest

from ft_pipeline import alerts

RUN = date(2026, 12, 1)


def _alert(rank, store, product, risk, date_type, days, donatable, surplus, eur, kg):
    return {"alert_id": f"{RUN}-{store}-L{rank}", "run_date": RUN, "store_id": store,
            "store_name": f"FreshTrack {store}", "manager_email": f"manager.{store.lower()}@example.com",
            "alert_rank": rank, "risk_level": risk, "product_id": "P00", "product_name": product,
            "lot_id": f"{store}-LOT{rank}", "date_type": date_type, "expiry_date": RUN, "days_to_expiry": days,
            "qty_on_hand": 30, "expected_sales_before_expiry": 30 - surplus, "expected_surplus": surplus,
            "value_at_risk_eur": eur, "kg_at_risk": kg, "donatable": donatable,
            "recommended_action": "Discount 50% now", "why": f"30 on hand, {surplus} at risk"}


@pytest.fixture
def sample():
    return pd.DataFrame([
        _alert(1, "ST01", "Salmon fillets 250g", "HIGH", "TGT", 0, True, 22, 82.0, 5.5),
        _alert(2, "ST01", "Baguette", "HIGH", "THT", 0, True, 43, 15.0, 10.8),
        _alert(3, "ST01", "Strawberries 400g", "MEDIUM", "THT", 1, True, 3, 5.0, 1.2),
        _alert(1, "ST02", "Pre-packed sandwich", "HIGH", "TGT", 0, False, 8, 9.0, 1.6),
    ])


def test_one_email_per_store_plus_foodbank(sample, monkeypatch):
    monkeypatch.delenv("ALERT_TEST_RECIPIENT", raising=False)
    msgs = alerts.build_messages(sample)
    names = [n for n, _ in msgs]
    assert names == ["store_ST01", "store_ST02", "foodbank"]
    assert msgs[0][1]["To"] == "manager.st01@example.com"
    assert "EUR 102 at risk" in msgs[0][1]["Subject"]


def test_foodbank_only_lists_donatable_high_risk_today(sample):
    subject, text, body = alerts.foodbank_email(sample)
    assert "Salmon" in text and "Baguette" in text
    assert "Strawberries" not in text            # MEDIUM, tomorrow
    assert "sandwich" not in text                 # not donatable
    assert "use-by: collect before closing today" in text


def test_test_recipient_redirects_everything(sample, monkeypatch):
    monkeypatch.setenv("ALERT_TEST_RECIPIENT", "me@example.com")
    assert all(m["To"] == "me@example.com" for _, m in alerts.build_messages(sample))


def test_dry_run_writes_readable_eml_files(sample, tmp_path, monkeypatch):
    monkeypatch.setattr(alerts, "OUTBOX", tmp_path)
    paths = alerts.deliver(alerts.build_messages(sample), RUN, send=False)
    assert len(paths) == 3
    msg = message_from_bytes(paths[0].read_bytes())
    assert msg.is_multipart()
    html = msg.get_payload()[1].get_payload(decode=True).decode()
    assert "Salmon fillets 250g" in html and "Food-safety rules always win" in html