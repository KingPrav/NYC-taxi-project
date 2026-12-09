"""Same-month DiD on a synthetic day table (numpy only, no Spark)."""

import datetime as dt

import numpy as np
import pandas as pd

from crisp import did


def _days(effect: float, season: float, seed: int = 0) -> pd.DataFrame:
    """2024 = before, 2025 = after. The treated-control gap swings with the month
    (season x sin), the same both years; after the event treated trips shift by effect."""
    rng = np.random.default_rng(seed)
    rows = []
    for year, period in ((2024, "pre"), (2025, "post")):
        for month in range(1, 13):
            swing = season * np.sin(2 * np.pi * (month - 1) / 12)
            for day in range(1, 29):
                for crz in (True, False):
                    gap = (swing if crz else 0.0) + (effect if crz and period == "post" else 0.0)
                    gap += rng.normal(0, 0.005)
                    rows.append(("hvfhv", year, month, dt.date(year, month, day), period, crz, 1000, 1000 * gap))
    return pd.DataFrame(rows, columns=["service", "year", "month", "pickup_date", "period", "crz_trip", "trips", "sum_gap_log"])


def test_same_month_removes_season_that_pooled_pre_keeps():
    rows = pd.DataFrame(did.estimate(_days(effect=np.log(0.97), season=0.05), reps=200, seed=1))
    same = rows[rows["basis"] == "same_month"].set_index("post")
    pooled = rows[rows["basis"] == "pooled_pre"].set_index("post")

    assert len(same) == 13  # 12 matched months + all_matched
    # Same-month: every month recovers the -3% effect.
    assert same["did_pct"].between(-3.5, -2.5).all()
    assert same.loc["all_matched", "ci_high_pct"] < 0
    # Pooled pre: monthly estimates carry the seasonal swing (about +-5 points).
    assert pooled.loc["2025-04", "did_pct"] > 0 > pooled.loc["2025-10", "did_pct"]
    # Pooled over the full year the season averages out.
    assert -3.5 < pooled.loc["all_post", "did_pct"] < -2.5


def test_same_month_skips_months_without_a_match():
    days = _days(effect=0.0, season=0.0)
    days = days[~((days["year"] == 2024) & (days["month"] > 6))]
    rows = pd.DataFrame(did.estimate(days, reps=100, seed=1))
    same = rows[rows["basis"] == "same_month"]
    assert set(same["post"]) == {f"2025-{m:02d}" for m in range(1, 7)} | {"all_matched"}
    row = same.set_index("post").loc["all_matched"]
    assert row["ci_low_pct"] < 0 < row["ci_high_pct"]
