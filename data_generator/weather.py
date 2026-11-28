"""Real daily weather for the 4 store cities (the `weather_daily` table).

Past days: actual weather from the Open-Meteo Historical Weather API (free, no key).
Future days (no weather measured yet): "climatology" -- the same calendar day
copied from a randomly chosen past year, so the future still has realistic
seasons, heatwaves and rainy weeks.

The download is saved to data/reference/weather_daily.csv and reused, so the
API is called only once. Use --refresh to download again.
"""
import argparse
import time
from datetime import date, timedelta

import numpy as np
import pandas as pd
import requests

from data_generator import config

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
CACHE_FILE = config.DATA_DIR / "reference" / "weather_daily.csv"
ARCHIVE_DELAY_DAYS = 7      # the archive lags a few days behind today


def fetch_actuals(store: pd.Series, start: date, end: date) -> pd.DataFrame:
    """Download actual daily weather for one store's city, one year at a time.

    Small requests stay under the free API's rate limit more easily than one big one.
    """
    parts = []
    year_start = start
    while year_start <= end:
        year_end = min(date(year_start.year, 12, 31), end)
        parts.append(_fetch_range(store, year_start, year_end))
        year_start = year_end + timedelta(days=1)
        time.sleep(2)                          # be polite to the free API
    return pd.concat(parts, ignore_index=True)


def _fetch_range(store: pd.Series, start: date, end: date) -> pd.DataFrame:
    """One API call: daily weather for one city between two dates."""
    params = {
        "latitude": store["latitude"],
        "longitude": store["longitude"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "daily": "temperature_2m_max,precipitation_sum,sunshine_duration",
        "timezone": "Europe/Amsterdam",
    }
    for attempt in range(5):                   # the free API sometimes says "too many requests"
        resp = requests.get(ARCHIVE_URL, params=params, timeout=60)
        if resp.status_code != 429:
            break
        wait = int(resp.headers.get("Retry-After", 15 * (attempt + 1)))
        print(f"  rate limited, waiting {wait} s and trying again ...")
        time.sleep(wait)
    resp.raise_for_status()
    daily = resp.json()["daily"]
    return pd.DataFrame({
        "store_id": store["store_id"],
        "weather_date": pd.to_datetime(daily["time"]).date,
        "temp_max_c": daily["temperature_2m_max"],
        "precipitation_mm": daily["precipitation_sum"],
        "sunshine_hours": np.array(daily["sunshine_duration"], dtype=float) / 3600,
        "source": "actual",
    })


def fill_future(actuals: pd.DataFrame, end: date, seed: int = config.SEED) -> pd.DataFrame:
    """Add days after the last actual day by copying the same day from a random past year."""
    rng = np.random.default_rng(seed)
    out = [actuals]
    for store_id, past in actuals.groupby("store_id"):
        by_day = past.set_index("weather_date")
        past_years = sorted({d.year for d in by_day.index
                             if date(d.year, 1, 1) in by_day.index and date(d.year, 12, 31) in by_day.index})
        d = max(by_day.index) + timedelta(days=1)
        rows = []
        while d <= end:
            year = int(rng.choice(past_years))
            day = 28 if (d.month, d.day) == (2, 29) else d.day   # leap day -> 28 Feb
            src = by_day.loc[date(year, d.month, day)]
            rows.append({"store_id": store_id, "weather_date": d,
                         "temp_max_c": src["temp_max_c"],
                         "precipitation_mm": src["precipitation_mm"],
                         "sunshine_hours": src["sunshine_hours"],
                         "source": f"climatology_{year}"})
            d += timedelta(days=1)
        out.append(pd.DataFrame(rows))
    return pd.concat(out, ignore_index=True)


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Round and keep values inside the rulebook ranges."""
    df = df.copy()
    df["temp_max_c"] = df["temp_max_c"].clip(-25, 42).round(1)
    df["precipitation_mm"] = df["precipitation_mm"].fillna(0).clip(0, 150).round(1)
    df["sunshine_hours"] = df["sunshine_hours"].fillna(0).clip(0, 17).round(1)
    return df.sort_values(["store_id", "weather_date"]).reset_index(drop=True)


def build_weather(refresh: bool = False, today: date | None = None) -> pd.DataFrame:
    """Return weather for every store and day from START_DATE to END_DATE."""
    if CACHE_FILE.exists() and not refresh:
        df = pd.read_csv(CACHE_FILE, parse_dates=["weather_date"])
        df["weather_date"] = df["weather_date"].dt.date
        return df

    today = today or date.today()
    last_actual = min(today - timedelta(days=ARCHIVE_DELAY_DAYS), config.END_DATE)
    stores = pd.read_csv(config.CONFIG_DIR / "stores.csv")

    parts = []
    for _, store in stores.iterrows():
        print(f"Downloading weather for {store['city']} ...")
        parts.append(fetch_actuals(store, config.START_DATE, last_actual))
    weather = clean(fill_future(pd.concat(parts, ignore_index=True), config.END_DATE))

    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    weather.to_csv(CACHE_FILE, index=False)
    return weather


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download and save store weather.")
    parser.add_argument("--refresh", action="store_true", help="download again")
    args = parser.parse_args()

    w = build_weather(refresh=args.refresh)
    print(f"\nWeather ready: {len(w)} rows in {CACHE_FILE}")
    print(w.groupby("store_id")["source"].apply(lambda s: (s == "actual").sum()).rename("actual_days").to_string())
    hottest = w.loc[w["temp_max_c"].idxmax()]
    print(f"\nHottest day: {hottest['weather_date']} in {hottest['store_id']}: {hottest['temp_max_c']} C")