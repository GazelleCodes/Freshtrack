"""All simulation assumptions in one place.

Change a number here, regenerate the data, and every later step picks it up.
"""
from datetime import date
from pathlib import Path

# --- Paths -------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = ROOT / "config"
DATA_DIR = ROOT / "data"

# --- Time periods ------------------------------------------------------------
START_DATE = date(2024, 1, 1)      # first day of history
GO_LIVE = date(2026, 12, 1)        # FreshTrack starts; history ends the day before
END_DATE = date(2027, 6, 30)       # last simulated day (future is simulated twice)

# --- Randomness --------------------------------------------------------------
SEED = 42                          # same seed = same data every run

# --- Demand: day of the week (Monday = 0) -------------------------------------
# Dutch shoppers buy most on Friday and Saturday; Sunday opening is shorter.
WEEKDAY_FACTOR = {0: 0.85, 1: 0.85, 2: 0.95, 3: 1.00, 4: 1.20, 5: 1.35, 6: 0.80}

# --- Demand: special days ----------------------------------------------------
# Extra demand on the busiest shopping days before holidays.
HOLIDAY_EVE_FACTOR = {
    "christmas_eve": 1.60,         # 24 December
    "dec_23": 1.40,                # 23 December
    "new_years_eve": 1.50,         # 31 December
    "easter_saturday": 1.30,       # day before Easter Sunday
}
HOLIDAY_FACTOR = 0.70              # open public holidays: fewer shoppers
KONINGSDAG_FACTOR = 0.90           # King's Day: many people out, some still shop

# Days the simulated stores are closed (no sales, no deliveries).
CLOSED_HOLIDAYS = {"Nieuwjaarsdag", "Eerste Kerstdag"}