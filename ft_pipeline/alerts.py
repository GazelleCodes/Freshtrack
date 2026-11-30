"""Step 7 of the daily DAG: e-mail the morning alerts.

    python -m ft_pipeline.alerts                  latest run_date, dry run (writes .eml files to outbox/)
    python -m ft_pipeline.alerts --run-date 2026-12-01
    python -m ft_pipeline.alerts --send           really send (needs the Gmail app password in .env)

One HTML e-mail per store (top-10 alerts with the "why" line and the action), plus one notice
for the food bank listing donatable surplus that must be collected today.
Staff always decide; food-safety rules always win.
"""
import argparse
import html
import os
import smtplib
from datetime import date
from email.message import EmailMessage
from email.utils import parseaddr
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

from data_generator import config

load_dotenv()
OUTBOX = config.ROOT / "outbox"

GREEN, CORAL, AMBER, INK, MUTED, LINE = "#0b5d45", "#ff6b4a", "#b7791f", "#1d2433", "#5b6478", "#e3ece7"


# --------------------------------------------------------------------------------------
# Reading the alerts from Gold
# --------------------------------------------------------------------------------------
def fetch_alerts(run_date: date | None = None) -> pd.DataFrame:
    """Read gold.fct_alerts through the Databricks SQL warehouse."""
    from databricks import sql                       # imported here so tests need no connection

    host = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
    catalog = os.environ.get("DATABRICKS_CATALOG", "freshtrack")
    where = f"run_date = DATE'{run_date}'" if run_date else \
        f"run_date = (SELECT MAX(run_date) FROM {catalog}.gold.fct_alerts)"
    query = f"SELECT * FROM {catalog}.gold.fct_alerts WHERE {where} ORDER BY store_id, alert_rank"
    with sql.connect(server_hostname=host, http_path=os.environ["DATABRICKS_HTTP_PATH"],
                     access_token=os.environ["DATABRICKS_TOKEN"]) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            columns = [c[0] for c in cur.description]
            return pd.DataFrame([tuple(r) for r in cur.fetchall()], columns=columns)


# --------------------------------------------------------------------------------------
# Building the e-mails
# --------------------------------------------------------------------------------------
def _pill(risk: str) -> str:
    color = CORAL if risk == "HIGH" else AMBER
    return (f'<span style="background:{color};color:#fff;border-radius:10px;padding:2px 8px;'
            f'font-size:11px;font-weight:bold;">{risk}</span>')


def store_email(alerts: pd.DataFrame) -> tuple[str, str, str]:
    """Subject, plain text and HTML for one store's alerts."""
    first = alerts.iloc[0]
    run_date = pd.to_datetime(first["run_date"]).date()
    n_high = int((alerts["risk_level"] == "HIGH").sum())
    eur = float(alerts["value_at_risk_eur"].fillna(0).sum())
    kg = float(alerts["kg_at_risk"].fillna(0).sum())
    subject = f"FreshTrack {run_date:%a %d %b}: {len(alerts)} alerts for {first['store_name']} (EUR {eur:.0f} at risk)"

    text_lines = [f"FreshTrack alerts for {first['store_name']} - {run_date:%A %d %B %Y}",
                  f"{len(alerts)} alerts, {n_high} HIGH, EUR {eur:.0f} and {kg:.0f} kg at risk", ""]
    rows = []
    for a in alerts.itertuples():
        text_lines.append(f"{a.alert_rank}. [{a.risk_level}] {a.product_name}: {a.why}\n   -> {a.recommended_action}")
        tag = "use-by" if a.date_type == "TGT" else ("best-before" if a.date_type == "THT" else "no date")
        rows.append(f"""
        <tr>
          <td style="padding:10px 8px;border-bottom:1px solid {LINE};color:{MUTED};font-size:13px;">{a.alert_rank}</td>
          <td style="padding:10px 8px;border-bottom:1px solid {LINE};">{_pill(a.risk_level)}</td>
          <td style="padding:10px 8px;border-bottom:1px solid {LINE};">
            <div style="font-weight:bold;color:{INK};font-size:14px;">{html.escape(a.product_name)}</div>
            <div style="color:{MUTED};font-size:12px;">{tag} &middot; lot {html.escape(a.lot_id)}</div>
            <div style="color:{INK};font-size:13px;margin-top:4px;">{html.escape(a.why)}</div>
          </td>
          <td style="padding:10px 8px;border-bottom:1px solid {LINE};color:{GREEN};font-size:13px;font-weight:bold;">
            {html.escape(a.recommended_action)}</td>
        </tr>""")
    text_lines += ["", "Staff decide. Food-safety rules always win: never sell or donate use-by (TGT) food after its date."]

    body = f"""<!DOCTYPE html>
<html><body style="margin:0;background:#f3f6f4;font-family:Segoe UI,Arial,sans-serif;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f3f6f4;padding:24px 0;">
<tr><td align="center">
<table role="presentation" width="640" cellpadding="0" cellspacing="0" style="background:#fff;border-radius:10px;overflow:hidden;">
  <tr><td style="background:{GREEN};padding:22px 28px;color:#fff;">
    <div style="font-size:12px;letter-spacing:2px;color:#b9f2d4;">FRESHTRACK &middot; MORNING ALERTS</div>
    <div style="font-size:22px;font-weight:bold;margin-top:6px;">{html.escape(first['store_name'])}</div>
    <div style="font-size:14px;color:#e6fff2;margin-top:2px;">{run_date:%A %d %B %Y}</div>
  </td></tr>
  <tr><td style="padding:18px 28px 6px 28px;">
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>
      <td style="width:33%;"><div style="font-size:24px;font-weight:bold;color:{CORAL};">{n_high}</div>
          <div style="font-size:12px;color:{MUTED};">high-risk batches</div></td>
      <td style="width:33%;"><div style="font-size:24px;font-weight:bold;color:{INK};">EUR {eur:.0f}</div>
          <div style="font-size:12px;color:{MUTED};">at risk</div></td>
      <td style="width:33%;"><div style="font-size:24px;font-weight:bold;color:{INK};">{kg:.0f} kg</div>
          <div style="font-size:12px;color:{MUTED};">of food at risk</div></td>
    </tr></table>
  </td></tr>
  <tr><td style="padding:8px 20px 4px 20px;">
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0">
      <tr style="text-align:left;color:{MUTED};font-size:11px;text-transform:uppercase;">
        <th style="padding:6px 8px;">#</th><th style="padding:6px 8px;">Risk</th>
        <th style="padding:6px 8px;">Product and why</th><th style="padding:6px 8px;">Do this</th></tr>
      {''.join(rows)}
    </table>
  </td></tr>
  <tr><td style="padding:16px 28px 24px 28px;color:{MUTED};font-size:12px;line-height:1.5;">
    You decide. <b style="color:{INK};">Food-safety rules always win:</b> never sell or donate use-by (TGT) food after its date.<br>
    Ranked by use-by first, then euros at risk. Maximum 10 alerts a day.
  </td></tr>
</table></td></tr></table></body></html>"""
    return subject, "\n".join(text_lines), body


def foodbank_email(alerts: pd.DataFrame) -> tuple[str, str, str] | None:
    """Notice for the food bank: donatable HIGH-risk surplus expiring today. None if there is nothing."""
    d = alerts[(alerts["risk_level"] == "HIGH") & alerts["donatable"].astype(bool) & (alerts["days_to_expiry"] == 0)]
    if d.empty:
        return None
    run_date = pd.to_datetime(d.iloc[0]["run_date"]).date()
    kg = float(d["kg_at_risk"].fillna(0).sum())
    subject = f"FreshTrack {run_date:%d %b}: about {kg:.0f} kg of food available for collection today"
    text = [f"Food available for collection today, {run_date:%A %d %B %Y} (estimate):", ""]
    rows = []
    for store, g in d.groupby("store_name"):
        text.append(store)
        for a in g.itertuples():
            note = "use-by: collect before closing today" if a.date_type == "TGT" else "best-before"
            text.append(f"  - about {a.expected_surplus:.0f} x {a.product_name} ({note})")
            rows.append(f"""<tr><td style="padding:6px 8px;border-bottom:1px solid {LINE};">{html.escape(store)}</td>
              <td style="padding:6px 8px;border-bottom:1px solid {LINE};">{html.escape(a.product_name)}</td>
              <td style="padding:6px 8px;border-bottom:1px solid {LINE};text-align:right;">~{a.expected_surplus:.0f}</td>
              <td style="padding:6px 8px;border-bottom:1px solid {LINE};color:{CORAL if a.date_type == 'TGT' else MUTED};">{note}</td></tr>""")
    text += ["", "Quantities are estimates; the store confirms at pick-up. Cold chain applies to chilled products."]
    body = f"""<!DOCTYPE html><html><body style="font-family:Segoe UI,Arial,sans-serif;background:#f3f6f4;padding:24px;">
<table width="640" cellpadding="0" cellspacing="0" style="background:#fff;border-radius:10px;margin:auto;">
<tr><td style="background:{GREEN};color:#fff;padding:20px 26px;">
  <div style="font-size:12px;letter-spacing:2px;color:#b9f2d4;">FRESHTRACK &middot; FOOD AVAILABLE TODAY</div>
  <div style="font-size:20px;font-weight:bold;margin-top:6px;">About {kg:.0f} kg ready for collection</div>
  <div style="font-size:13px;color:#e6fff2;">{run_date:%A %d %B %Y}</div></td></tr>
<tr><td style="padding:16px 18px;"><table width="100%" cellpadding="0" cellspacing="0" style="font-size:13px;color:{INK};">
  <tr style="text-align:left;color:{MUTED};font-size:11px;text-transform:uppercase;">
    <th style="padding:6px 8px;">Store</th><th style="padding:6px 8px;">Product</th>
    <th style="padding:6px 8px;text-align:right;">Units</th><th style="padding:6px 8px;">Note</th></tr>
  {''.join(rows)}</table></td></tr>
<tr><td style="padding:4px 26px 20px 26px;color:{MUTED};font-size:12px;">Quantities are estimates; the store confirms at pick-up.
  Chilled products: keep the cold chain.</td></tr></table></body></html>"""
    return subject, "\n".join(text), body


# --------------------------------------------------------------------------------------
# Sending (or writing .eml files in dry-run mode)
# --------------------------------------------------------------------------------------
def make_message(subject: str, text: str, body: str, to: str) -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = os.environ.get("ALERT_FROM", "FreshTrack <freshtrack@example.com>")
    msg["To"] = to
    msg.set_content(text)
    msg.add_alternative(body, subtype="html")
    return msg


def deliver(messages: list[tuple[str, EmailMessage]], run_date: date, send: bool) -> list[Path]:
    """Dry run: write .eml files to outbox/<run_date>/. Send: deliver through Gmail SMTP."""
    if not send:
        folder = OUTBOX / str(run_date)
        folder.mkdir(parents=True, exist_ok=True)
        paths = []
        for name, msg in messages:
            p = folder / f"{name}.eml"
            p.write_bytes(bytes(msg))
            paths.append(p)
        return paths
    user, password = os.environ["SMTP_USER"], os.environ["SMTP_APP_PASSWORD"]
    with smtplib.SMTP(os.environ.get("SMTP_HOST", "smtp.gmail.com"), int(os.environ.get("SMTP_PORT", 587))) as s:
        s.starttls()
        s.login(user, password)
        for _, msg in messages:
            s.send_message(msg)
    return []


def build_messages(alerts: pd.DataFrame) -> list[tuple[str, EmailMessage]]:
    """One message per store plus the food-bank notice. ALERT_TEST_RECIPIENT redirects everything."""
    test_to = os.environ.get("ALERT_TEST_RECIPIENT", "").strip()
    messages = []
    for store_id, g in alerts.groupby("store_id"):
        g = g.sort_values("alert_rank")
        subject, text, body = store_email(g)
        to = test_to or g.iloc[0]["manager_email"]
        messages.append((f"store_{store_id}", make_message(subject, text, body, to)))
    fb = foodbank_email(alerts)
    if fb:
        to = test_to or os.environ.get("FOODBANK_EMAIL") or os.environ.get("DATA_TEAM_EMAIL", "")
        messages.append(("foodbank", make_message(*fb, to)))
    return messages


def main(run_date: date | None, send: bool) -> None:
    alerts = fetch_alerts(run_date)
    if alerts.empty:
        print("No alerts found for that run_date.")
        return
    rd = pd.to_datetime(alerts.iloc[0]["run_date"]).date()
    messages = build_messages(alerts)
    for name, msg in messages:
        print(f"  {name:<12} to {parseaddr(msg['To'])[1] or '(none)':<32} {msg['Subject']}")
    paths = deliver(messages, rd, send=send and os.environ.get("FRESHTRACK_EMAIL_DRY_RUN", "true").lower() != "true")
    if paths:
        print(f"\nDry run: {len(paths)} e-mails written to {paths[0].parent}")
    else:
        print(f"\nSent {len(messages)} e-mails.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="E-mail the FreshTrack morning alerts.")
    parser.add_argument("--run-date", type=date.fromisoformat, default=None)
    parser.add_argument("--send", action="store_true", help="send for real (also set FRESHTRACK_EMAIL_DRY_RUN=false)")
    args = parser.parse_args()
    main(args.run_date, args.send)