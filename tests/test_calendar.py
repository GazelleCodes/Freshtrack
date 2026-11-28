"""Checks on the Dutch calendar (rulebook: calendar_nl)."""
from datetime import date

from data_generator.calendar_nl import build_calendar, dutch_holidays


def test_known_dutch_holidays():
    h = dutch_holidays(2025)
    assert h[date(2025, 4, 20)] == "Eerste Paasdag"      # Easter 2025
    assert h[date(2025, 4, 26)] == "Koningsdag"          # 27 April 2025 is a Sunday
    assert h[date(2025, 5, 29)] == "Hemelvaartsdag"
    assert h[date(2025, 12, 25)] == "Eerste Kerstdag"


def test_calendar_rules():
    cal = build_calendar()
    assert cal["cal_date"].is_unique
    christmas = cal[cal["cal_date"] == date(2025, 12, 25)].iloc[0]
    assert christmas["store_closed"] and christmas["demand_factor"] == 0
    eve = cal[cal["cal_date"] == date(2025, 12, 24)].iloc[0]
    assert eve["demand_factor"] > 1.4                     # busiest day of the year
    # holiday_name filled exactly when is_holiday is true
    assert ((cal["holiday_name"] != "") == cal["is_holiday"]).all()