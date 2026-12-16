from datetime import date, datetime

import pandas as pd

from ft_pipeline.app_publish import build_payload

RUN = date(2026, 12, 16)


def _row(store, rank, product, risk, date_type, days, donatable, on_hand, sales, surplus, eur, kg):
    return {"alert_id": f"{RUN}-{store}-L{rank}", "run_date": RUN, "store_id": store,
            "store_name": f"FreshTrack {store}", "manager_email": f"manager.{store.lower()}@example.com",
            "alert_rank": rank, "risk_level": risk, "product_name": product, "date_type": date_type,
            "expiry_date": pd.Timestamp(RUN) + pd.Timedelta(days=days), "days_to_expiry": days,
            "qty_on_hand": on_hand, "expected_sales_before_expiry": sales, "expected_surplus": surplus,
            "value_at_risk_eur": eur, "kg_at_risk": kg, "donatable": donatable,
            "recommended_action": "Discount 50% now", "why": "x"}


def _df():
    return pd.DataFrame([
        _row("ST02", 1, "Salad", "HIGH", "TGT", 0, True, 26, 14.2, 11.8, 16.6, 2.95),
        _row("ST01", 2, "Yoghurt", "MEDIUM", "THT", 3, False, 24, 18, 6, 7.4, 3.0),
        _row("ST01", 1, "Minced beef", "HIGH", "TGT", 1, False, 34, 12, 22, 103.2, 11.0),
    ])


def test_groups_per_store_in_rank_order():
    p = build_payload(_df(), RUN, now=datetime(2026, 12, 16, 6, 21))
    assert p["run_date"] == "2026-12-16" and p["updated_at"] == "06:21"
    assert [s["id"] for s in p["stores"]] == ["ST01", "ST02"]
    assert [a["name"] for a in p["stores"][0]["alerts"]] == ["Minced beef", "Yoghurt"]


def test_alert_fields_for_the_app():
    beef = build_payload(_df(), RUN)["stores"][0]["alerts"][0]
    assert beef["when"] == "expires tomorrow" and beef["level"] == "HIGH"
    assert (beef["onHand"], beef["sell"], beef["risk"], beef["eur"], beef["kg"]) == (34, 12, 22, 103, 11.0)
    assert beef["safety"] == "Use-by: never sold or donated after 17 Dec."
    salad = build_payload(_df(), RUN)["stores"][1]["alerts"][0]
    assert salad["when"] == "expires today" and "food bank" in salad["safety"]


def test_no_email_addresses_in_the_app_data():
    assert "@" not in str(build_payload(_df(), RUN))