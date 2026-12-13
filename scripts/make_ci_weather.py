"""Write made-up (but realistic) weather for the test robot on GitHub, so the tests need no internet.

    python scripts/make_ci_weather.py           only if data/reference/weather_daily.csv does not exist
    python scripts/make_ci_weather.py --force   overwrite (never do this on your laptop: you would lose the real weather)

Same columns as data_generator/weather.py writes, with source = "synthetic_ci": a seasonal wave
(warm summers, cold winters), random day-to-day changes, dry days and showers. Good enough for the
tests, which check the pipeline's logic, not real weather.
"""
import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_generator import config  # noqa: E402
from data_generator.weather import CACHE_FILE  # noqa: E402


def synthetic_weather(seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    days = pd.date_range(config.START_DATE, config.END_DATE, freq="D")
    season = np.sin(2 * np.pi * (days.day_of_year.to_numpy() - 110) / 365.25)    # +1 in July, -1 in January
    stores = pd.read_csv(config.CONFIG_DIR / "stores.csv")
    parts = []
    for store_id in stores["store_id"]:
        n = len(days)
        temp = 13 + 9 * season + rng.normal(0, 3, n)
        rain = np.where(rng.random(n) < 0.45, rng.gamma(0.8, 4.0, n), 0.0)
        sun = 5 + 3.5 * season + rng.normal(0, 2, n) - 0.3 * rain
        parts.append(pd.DataFrame({
            "store_id": store_id,
            "weather_date": days.date,
            "temp_max_c": np.clip(temp, -25, 42).round(1),
            "precipitation_mm": np.clip(rain, 0, 150).round(1),
            "sunshine_hours": np.clip(sun, 0, 17).round(1),
            "source": "synthetic_ci",
        }))
    return pd.concat(parts, ignore_index=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Synthetic weather for CI.")
    parser.add_argument("--force", action="store_true", help="overwrite an existing weather file")
    args = parser.parse_args()
    if CACHE_FILE.exists() and not args.force:
        sys.exit(f"{CACHE_FILE} already exists (real weather?). Not overwritten. Use --force only in CI.")
    w = synthetic_weather()
    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    w.to_csv(CACHE_FILE, index=False)
    print(f"Synthetic weather written: {len(w):,} rows to {CACHE_FILE}")
    