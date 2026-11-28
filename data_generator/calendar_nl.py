"""Dutch calendar: weekdays, public holidays, closed days and a demand factor per day."""
from datetime import date, timedelta

import pandas as pd
from dateutil.easter import easter

from data_generator import config


def dutch_holidays(year: int) -> dict:
    """Return {date: holiday name} for the Dutch public holidays of one year."""
    e = easter(year)
    kings_day = date(year, 4, 27)
    if kings_day.weekday() == 6:               # on a Sunday it moves to Saturday 26 April
        kings_day = date(year, 4, 26)
    return {
        date(year, 1, 1): "Nieuwjaarsdag",
        e - timedelta(days=2): "Goede Vrijdag",
        e: "Eerste Paasdag",
        e + timedelta(days=1): "Tweede Paasdag",
        kings_day: "Koningsdag",
        date(year, 5, 5): "Bevrijdingsdag",
        e + timedelta(days=39): "Hemelvaartsdag",
        e + timedelta(days=49): "Eerste Pinksterdag",
        e + timedelta(days=50): "Tweede Pinksterdag",
        date(year, 12, 25): "Eerste Kerstdag",
        date(year, 12, 26): "Tweede Kerstdag",
    }


def _eve_factor(d: date) -> float:
    """Extra demand on the shopping days just before big holidays."""
    f = config.HOLIDAY_EVE_FACTOR
    if (d.month, d.day) == (12, 24):
        return f["christmas_eve"]
    if (d.month, d.day) == (12, 23):
        return f["dec_23"]
    if (d.month, d.day) == (12, 31):
        return f["new_years_eve"]
    if d == easter(d.year) - timedelta(days=1):
        return f["easter_saturday"]
    return 1.0


def build_calendar(start: date = config.START_DATE, end: date = config.END_DATE) -> pd.DataFrame:
    """One row per day: the `calendar_nl` table from the validation rulebook."""
    holidays = {}
    for year in range(start.year, end.year + 1):
        holidays.update(dutch_holidays(year))

    rows = []
    d = start
    while d <= end:
        name = holidays.get(d)
        closed = name in config.CLOSED_HOLIDAYS
        factor = config.WEEKDAY_FACTOR[d.weekday()] * _eve_factor(d)
        if name == "Koningsdag":
            factor *= config.KONINGSDAG_FACTOR
        elif name and not closed:
            factor *= config.HOLIDAY_FACTOR
        rows.append({
            "cal_date": d,
            "weekday": d.weekday(),            # Monday = 0
            "is_holiday": name is not None,
            "holiday_name": name or "",
            "store_closed": closed,
            "demand_factor": 0.0 if closed else round(factor, 3),
        })
        d += timedelta(days=1)
    return pd.DataFrame(rows)


if __name__ == "__main__":
    cal = build_calendar()
    print(cal.head(10).to_string(index=False))
    print(f"\n{len(cal)} days, {cal['is_holiday'].sum()} holidays, "
          f"{cal['store_closed'].sum()} closed days")