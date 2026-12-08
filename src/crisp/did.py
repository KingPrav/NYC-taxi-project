"""Difference-in-differences on travel-time gaps, with day-clustered bootstrap CIs.

    python -m crisp.did --config configs/local.yaml
    python -m crisp.did --config configs/placebo_local.yaml

The gap already removes what the pre-toll model can explain (route, distance, hour,
day of week). DiD then removes what it cannot but that hit every trip alike, such as
weather or a citywide traffic trend:

    DiD = (treated gap after - treated gap before) - (control gap after - control gap before)

treated = trips that start or end in the toll zone (crz_trip), control = all others.
"Before" pools every pre-event day; "after" is reported for each post month and pooled.
Gaps are trip-weighted means of the log gap; DiD is reported as a percentage.

Confidence intervals: resample whole days with replacement within each month, keeping a
day's treated and control trips together, and recompute DiD (1000 times by default).
Trips on the same day share weather and events, so resampling trips would understate
the uncertainty. With few days (one local month) the intervals are honestly wide.

With fewer than 20 days on either side the bootstrap tends to give intervals that are too
narrow (too few independent days); such rows carry few_days_warning = True.

Spark only produces the small day-level table; the bootstrap runs in numpy.
Output: results/did/<model>_did.csv
"""

from __future__ import annotations

import sys
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from crisp.config import base_parser, load_config
from crisp.score import cells_path
from crisp.spark import get_spark
from crisp.storage import results_path, write_text

PRE_PERIODS = ("pre", "pre_heldout")
# A bootstrap over few days tends to give intervals that are too narrow; flag it.
MIN_RELIABLE_DAYS = 20
# Column order of the per-day arrays: treated trips, treated sum, control trips, control sum.
NT, ST, NC, SC = range(4)


def day_table(spark, cfg: dict, name: str) -> pd.DataFrame:
    cells = spark.read.parquet(cells_path(cfg, name))
    return (
        cells.groupBy("service", "year", "month", "pickup_date", "period", "crz_trip")
        .agg(F.sum("trips").alias("trips"), F.sum("sum_gap_log").alias("sum_gap_log"))
        .toPandas()
    )


def _blocks(days: pd.DataFrame) -> Dict[Tuple[int, int, str], np.ndarray]:
    """One array per (year, month, period) block: a row per day with NT, ST, NC, SC."""
    wide = days.pivot_table(
        index=["year", "month", "period", "pickup_date"],
        columns="crz_trip",
        values=["trips", "sum_gap_log"],
        aggfunc="sum",
        fill_value=0,
    )
    get = lambda col, flag: wide[(col, flag)] if (col, flag) in wide.columns else 0.0  # noqa: E731
    arr = pd.DataFrame(
        {
            "nt": get("trips", True),
            "st": get("sum_gap_log", True),
            "nc": get("trips", False),
            "sc": get("sum_gap_log", False),
        }
    ).reset_index()
    return {
        (int(y), int(m), p): g[["nt", "st", "nc", "sc"]].to_numpy(dtype=float)
        for (y, m, p), g in arr.groupby(["year", "month", "period"])
    }


def _gap(sums: np.ndarray, n: int, s: int) -> np.ndarray:
    with np.errstate(invalid="ignore", divide="ignore"):
        return sums[..., s] / sums[..., n]


def _did(pre: np.ndarray, post: np.ndarray) -> np.ndarray:
    return (_gap(post, NT, ST) - _gap(post, NC, SC)) - (_gap(pre, NT, ST) - _gap(pre, NC, SC))


def estimate(days: pd.DataFrame, reps: int, seed: int) -> List[dict]:
    """DiD for each post month and for all post months pooled, one service's days."""
    blocks = _blocks(days)
    pre_keys = [k for k in blocks if k[2] in PRE_PERIODS]
    post_keys = sorted(k for k in blocks if k[2] == "post")
    if not pre_keys or not post_keys:
        return []

    rng = np.random.default_rng(seed)
    actual = {k: v.sum(axis=0) for k, v in blocks.items()}
    boot = {}
    for k, v in blocks.items():
        idx = rng.integers(0, len(v), size=(reps, len(v)))
        boot[k] = v[idx].sum(axis=1)  # reps x 4

    pre_actual = sum(actual[k] for k in pre_keys)
    pre_boot = sum(boot[k] for k in pre_keys)

    targets = [(f"{y}-{m:02d}", [(y, m, p)]) for (y, m, p) in post_keys]
    if len(post_keys) > 1:
        targets.append(("all_post", post_keys))

    rows = []
    for label, keys in targets:
        post_actual = sum(actual[k] for k in keys)
        post_boot = sum(boot[k] for k in keys)
        point = float(_did(pre_actual, post_actual))
        draws = _did(pre_boot, post_boot)
        draws = draws[np.isfinite(draws)]
        lo, hi = np.percentile(draws, [2.5, 97.5])
        # Two-sided bootstrap p-value: how often the draws land on the other side of zero.
        p = min(1.0, 2 * min((draws <= 0).mean(), (draws >= 0).mean()))
        pct = lambda v: round(100 * float(np.expm1(v)), 3)  # noqa: E731
        rows.append(
            {
                "post": label,
                "did_log": round(point, 6),
                "did_pct": pct(point),
                "ci_low_pct": pct(lo),
                "ci_high_pct": pct(hi),
                "p_value": round(float(p), 4),
                "treated_pre_gap_pct": pct(_gap(pre_actual, NT, ST)),
                "treated_post_gap_pct": pct(_gap(post_actual, NT, ST)),
                "control_pre_gap_pct": pct(_gap(pre_actual, NC, SC)),
                "control_post_gap_pct": pct(_gap(post_actual, NC, SC)),
                "pre_days": int(sum(len(blocks[k]) for k in pre_keys)),
                "post_days": int(sum(len(blocks[k]) for k in keys)),
                "treated_trips": int(pre_actual[NT] + post_actual[NT]),
                "control_trips": int(pre_actual[NC] + post_actual[NC]),
                "few_days_warning": bool(
                    min(sum(len(blocks[k]) for k in pre_keys), sum(len(blocks[k]) for k in keys)) < MIN_RELIABLE_DAYS
                ),
            }
        )
    return rows


def run(spark, cfg: dict) -> pd.DataFrame:
    name = cfg["model"]["name"]
    analysis = cfg.get("analysis") or {}
    reps = int(analysis.get("bootstrap_reps", 1000))
    seed = int(cfg.get("seed", 42))

    days = day_table(spark, cfg, name)
    rows = []
    for service in sorted(days["service"].unique()) + ["all"]:
        subset = days if service == "all" else days[days["service"] == service]
        for row in estimate(subset, reps, seed):
            rows.append({"model": name, "service": service, **row})
    if not rows:
        raise SystemExit("Need both pre-event and post-event trips. Check analysis.event_start and model.score_months.")
    result = pd.DataFrame(rows)
    write_text(spark, results_path(cfg, "did", f"{name}_did.csv"), result.to_csv(index=False))

    print(f"Difference-in-differences ({reps} day-clustered bootstrap draws), model {name}")
    print(f"{'service':8} {'post':9} {'DiD':>8} {'95% CI':>20} {'p':>7} {'days pre/post':>14}")
    for r in rows:
        ci = f"[{r['ci_low_pct']:.2f}, {r['ci_high_pct']:.2f}]"
        print(
            f"{r['service']:8} {r['post']:9} {r['did_pct']:>7.2f}% {ci:>20} {r['p_value']:>7.3f} "
            f"{r['pre_days']:>6}/{r['post_days']:<6}" + ("  ! few days: CI likely too narrow" if r["few_days_warning"] else "")
        )
    return result


def main(argv=None) -> int:
    parser = base_parser("Difference-in-differences on travel-time gaps.")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.set)
    spark = get_spark(cfg, "crisp-did")
    try:
        run(spark, cfg)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
