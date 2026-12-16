"""Publish this morning's alerts to the store-manager app (GitHub Pages).

    python -m ft_pipeline.app_publish 2026-12-16     # by hand, for one date

The app is a static page at https://<user>.github.io/<repo>/app/ . It loads docs/app/alerts.json.
This module reads the alerts from gold.fct_alerts (the same rows the e-mails use), turns them into
that JSON, and uploads it with the GitHub API, so no git is needed inside the Airflow container.

Settings (.env):
    GITHUB_TOKEN          fine-grained token, only this repo, "Contents: Read and write"
    GITHUB_REPO           e.g. GazelleCodes/Freshtrack
    GITHUB_BRANCH         default master
    FRESHTRACK_APP_DRY_RUN=true   write outbox/alerts.json instead of uploading
"""
import base64
import json
import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pandas as pd

APP_PATH = "docs/app/alerts.json"
TZ = ZoneInfo("Europe/Amsterdam")
WORDS = {"TGT": "expires", "THT": "best before", "NONE": "ripe until"}


def _when(date_type: str, days: int, expiry: date) -> str:
    word = WORDS.get(date_type, "ripe until")
    if days <= 0:
        return f"{word} today"
    if days == 1:
        return f"{word} tomorrow"
    return f"{word} {expiry:%A}"


def _safety(date_type: str, donatable: bool, days: int, expiry: date) -> str:
    day = f"{expiry.day} {expiry:%b}"
    if date_type == "TGT":
        if donatable and days <= 0:
            return "Use-by: the food bank must collect it before closing today."
        if donatable:
            return f"Use-by: can be donated until {day}, never after."
        return f"Use-by: never sold or donated after {day}."
    if date_type == "THT":
        return ("Best-before: a quality date, so it can still be donated." if donatable
                else "Best-before: a quality date, not a safety date.")
    return "No printed date: estimated from the delivery."


def _alert(row) -> dict:
    expiry = pd.to_datetime(row["expiry_date"]).date()
    days = int(row["days_to_expiry"])
    date_type = str(row["date_type"]) if pd.notna(row["date_type"]) else "NONE"
    donatable = bool(row["donatable"])
    on_hand = int(round(float(row["qty_on_hand"])))
    risk = max(1, int(round(float(row["expected_surplus"]))))
    sell = max(0, min(on_hand - risk, int(round(float(row["expected_sales_before_expiry"])))))
    action = str(row["recommended_action"])
    return {
        "id": str(row["alert_id"]),
        "name": str(row["product_name"]),
        "level": "HIGH" if row["risk_level"] == "HIGH" else "MEDIUM",
        "date": date_type,
        "when": _when(date_type, days, expiry),
        "onHand": on_hand, "sell": sell, "risk": risk,
        "eur": int(round(float(row["value_at_risk_eur"] or 0))),
        "kg": round(float(row["kg_at_risk"] or 0), 1),
        "donatable": donatable,
        "short": action, "action": action,
        "safety": _safety(date_type, donatable, days, expiry),
    }


def build_payload(alerts: pd.DataFrame, run_date: date, now: datetime | None = None) -> dict:
    """The JSON the app reads. No e-mail addresses or other personal data go in it."""
    now = now or datetime.now(TZ)
    stores = []
    for (store_id, store_name), g in alerts.sort_values(["store_id", "alert_rank"]).groupby(
            ["store_id", "store_name"], sort=True):
        stores.append({"id": str(store_id), "name": str(store_name),
                       "alerts": [_alert(r) for _, r in g.iterrows()]})
    return {"run_date": str(run_date), "updated_at": f"{now:%H:%M}", "stores": stores}


def upload(payload: dict, run_date: date) -> str:
    """Create or replace docs/app/alerts.json on GitHub. Returns the commit URL."""
    import requests
    repo = os.environ["GITHUB_REPO"]
    branch = os.environ.get("GITHUB_BRANCH", "master")
    url = f"https://api.github.com/repos/{repo}/contents/{APP_PATH}"
    headers = {"Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
               "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    current = requests.get(url, headers=headers, params={"ref": branch}, timeout=30)
    if current.status_code not in (200, 404):
        raise RuntimeError(f"GitHub said {current.status_code}: {current.text[:300]}")
    body = {"message": f"App alerts for {run_date} [skip ci]", "branch": branch,
            "content": base64.b64encode(json.dumps(payload, indent=1).encode()).decode()}
    if current.status_code == 200:
        body["sha"] = current.json()["sha"]
    r = requests.put(url, headers=headers, json=body, timeout=30)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"Upload to GitHub failed ({r.status_code}): {r.text[:300]}")
    return r.json()["commit"]["html_url"]


def main(run_date: date) -> None:
    from ft_pipeline import alerts as alerts_mod
    df = alerts_mod.fetch_alerts(run_date)
    if df.empty:
        raise RuntimeError(f"No alerts in gold.fct_alerts for {run_date}: nothing to publish")
    payload = build_payload(df, run_date)
    n = sum(len(s["alerts"]) for s in payload["stores"])
    if os.environ.get("FRESHTRACK_APP_DRY_RUN", "false").lower() == "true":
        from ft_pipeline.alerts import OUTBOX
        OUTBOX.mkdir(parents=True, exist_ok=True)
        (OUTBOX / "alerts.json").write_text(json.dumps(payload, indent=1), encoding="utf-8")
        print(f"Dry run: {n} alerts for {len(payload['stores'])} stores written to {OUTBOX / 'alerts.json'}")
        return
    print(f"Published {n} alerts for {len(payload['stores'])} stores: {upload(payload, run_date)}")


if __name__ == "__main__":
    main(date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else datetime.now(TZ).date())