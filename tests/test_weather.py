"""Checks on the weather logic, without calling the internet."""
from datetime import date, timedelta

import pandas as pd

from data_generator.weather import clean, fill_future


def _fake_actuals():
    """Two full years of made-up weather for one store."""
    days = [date(2024, 1, 1) + timedelta(days=i) for i in range(731)]   # 2024-01-01 .. 2025-12-31
    return pd.DataFrame({
        "store_id": "ST01",
        "weather_date": days,
        "temp_max_c": [d.month * 2.0 for d in days],
        "precipitation_mm": 1.0,
        "sunshine_hours": 5.0,
        "source": "actual",
    })


def test_future_is_filled_with_the_same_calendar_day():
    w = fill_future(_fake_actuals(), end=date(2026, 3, 31))
    future = w[w["weather_date"] > date(2025, 12, 31)]
    assert len(future) == 90                                   # Jan-Mar 2026
    assert future["source"].str.startswith("climatology_").all()
    # temperature was set to month * 2, so a copied March day must say 6.0
    march = future[[d.month == 3 for d in future["weather_date"]]]
    assert (march["temp_max_c"] == 6.0).all()


def test_clean_keeps_rulebook_ranges():
    df = pd.DataFrame({"store_id": ["ST01"] * 3,
                       "weather_date": [date(2025, 1, d) for d in (1, 2, 3)],
                       "temp_max_c": [-40.0, 20.04, 50.0],
                       "precipitation_mm": [-1.0, None, 200.0],
                       "sunshine_hours": [-2.0, 30.0, None],
                       "source": "actual"})
    out = clean(df)
    assert out["temp_max_c"].between(-25, 42).all()
    assert out["precipitation_mm"].between(0, 150).all()
    assert out["sunshine_hours"].between(0, 17).all()