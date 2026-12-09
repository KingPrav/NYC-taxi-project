# CRISP results

What the NYC congestion toll (from 5 January 2025) did to trip speeds, from 2023–2025
TLC trip records (843.8M trips read, 803.9M kept). Figures are in `results/figures/`
and are rebuilt with `python -m crisp.figures`.

## Method in one paragraph

A gradient-boosted tree model, trained on 2023 only, predicts how long each trip
*should* take from route, distance, hour, day of week and company. For every trip in
2024 (before the toll) and 2025 (after) we take the gap between the actual and
predicted time (log scale). The treated group is trips that start or end in the
Congestion Relief Zone; the control group is all other trips. Difference-in-differences
compares how the treated gap changed with how the control gap changed, so anything
that hit the whole city (weather, a citywide trend) cancels out. Each 2025 month is
compared with **the same month of 2024**, and the headline is the mean over the 12
months. 95% confidence intervals come from a bootstrap that resamples whole days.

## Headline

| | DiD, 2025 vs 2024 (same month) | 95% CI | p |
|---|---|---|---|
| All trips | **−2.02%** | [−2.51, −1.57] | <0.001 |
| Uber/Lyft | **−2.23%** | [−2.68, −1.80] | <0.001 |
| Yellow taxi | **−2.01%** | [−2.57, −1.48] | <0.001 |

Trips to, from or within the toll zone became about **2% faster** relative to other
trips than the pre-toll model predicts. On a typical 20-minute zone trip that is
roughly 25 seconds.

**The effect fades over the year** (figure `did_same_month.png`):

| | Jan–Apr | May–Oct | Nov–Dec |
|---|---|---|---|
| Uber/Lyft | −3.9% | −1.7% | −0.3% |
| Yellow taxi | −2.7% | −1.8% | −1.1% |

January–April is clearly significant every month; by November–December the
intervals include zero. Possible reasons, not tested here: traffic adapting back
(induced demand), or seasonal holiday congestion swamping the effect.
`daily_gap.png` shows the break: within days of 5 January 2025 the toll-zone gap falls
to about −8%, below the −5% of early January 2024, and stays below the 2024 line until
the late-year holiday peak.

## Does the design hold? Placebo test

Same pipeline, pretending the toll started on 5 January **2024** (no real toll): train
on 2023 H1, compare July–December 2024 with July–December 2023.

| | Placebo DiD (same month) | 95% CI |
|---|---|---|
| All trips | +0.41% | [−0.36, +1.16] |
| Uber/Lyft | −0.23% | [−0.97, +0.47] |
| Yellow taxi | +0.98% | [+0.02, +1.93] |

All within the ±2% target, and the pooled and Uber/Lyft intervals include zero. Yellow
taxis are borderline (p = 0.048), so the yellow estimate carries about ±1 point of
design noise. Over the same months (July–December) the real effect is −1.25% for
Uber/Lyft against a placebo of −0.23%.

## Why "same month"

Comparing each 2025 month with **all of 2024 pooled** gives monthly estimates from −7.7%
(January) to +5.2% (December). The placebo, with no toll, follows nearly the same curve
(`season_confound.png`): the treated–control gap simply moves with the season.
Comparing like months removes that. Over a full year the season averages out, so the
pooled full-year estimate (−1.90% [−2.44, −1.39]) agrees with the headline.

## Where (zone maps)

`zone_map_hvfhv.png` and `zone_map_yellow.png` show, by pickup zone, the change in gap
from 2024 to 2025 relative to zones outside the toll zone (full year vs full year, so
season cancels). The toll zone is uniformly faster (about −2%). Outside it, the Bronx
also looks faster and south-east Queens (around JFK) slower. These are descriptive,
one zone at a time, with no intervals: worth a mention, not a claim.

## Model

Held-out 2023 test days (93 days, 2.0M trips): GBT R²(log) 0.860, RMSE 5.57 min,
MAPE 20.5%, 26% lower RMSE than a route-median baseline and better than linear
regression (`model.png`). 80% prediction intervals cover 80.0% of test trips.

## Scaling and cost (Phase 5)

Same pipeline (clean, train, score) on 1, 6 and 12 months, 2 vs 4 m5.xlarge workers,
one fresh cluster per run (`scaling.png`, `results/scaling/bench_summary.md`).

- Doubling workers gives 1.16× (1 month) to 1.35× (12 months) overall; train and score
  reach 1.6×. Cleaning barely scales (1.08×): it reads a few large files from S3.
- Fixed cost dominates small runs: about 4 minutes of cluster startup each time.
- Cost per million trips falls from $0.009 (1 month) to $0.002 (12 months) on 2 workers;
  4 workers is about 25% faster for about 25% more money.

**Total AWS spend:** about $3.70 (Phase 4, all smoke runs included) + $2.74 (Phase 5)
+ the DiD rerun, about $7 of the $80 budget. Account B (teammate's) was the
reserve and was not needed.

## Data quality notes

- 4.7% of trip records are dropped by cleaning (impossible speeds, durations, zones).
- Yellow-taxi refund rows (negative fares) rose from about 2% to 9.5% of records in
  2025; they are dropped and the original trips kept.

## Limits

- Speed only: the analysis says nothing about trip counts, mode shift or revenue.
- The control group (trips outside the zone) may itself be affected by the toll, for
  example through diverted traffic; that would bias the estimate towards zero.
- Trip time is a proxy for road speed: it includes pickup behaviour and routing changes.
