# CRISP build phases

Each phase ends with working code, tests, and a commit, so we can review and change
direction before the next one. Cloud spending starts only in Phase 4.

| Phase | What it delivers | Runs on | Status |
|---|---|---|---|
| 1. Data foundation | Repo layout, config, TLC downloader, cleaning job with named rules, CRZ toll labels, per-month data-quality reports, tests | Laptop | Done |
| 2. Counterfactual model | Pre-toll training set (10% sample, split by day), median baseline, linear fixed-effects baseline, GBTRegressor; RMSE / MAE / R²; scoring 2025 trips into a travel-time gap | Laptop (1 month) | **In review** |
| 3. Causal checks | 2023→2024 placebo test, event-study difference-in-differences with bootstrap CIs, conformal 80% prediction intervals | Laptop | Planned |
| 4. Cloud pipeline | Terraform: S3 + Iceberg, Glue catalog, ingestion Lambda + EventBridge, Step Functions, EMR; full 2023–2025 run in Account A | AWS Account A | Planned |
| 5. Scaling and cost | 1 / 6 / 18 months × 2 and 4 workers; EMR vs EMR Serverless if allowed; cost per run | AWS Account B | Planned |
| 6. Results | Zone-level effects (causal forest, optional), choropleth maps, final report figures | Laptop | Planned |

## Phase 1 decisions to review

1. **Treatment group = trips that start or end in the 38 CRZ zones** (`crz_trip`).
   It is built from zone IDs, so it means the same thing in 2024 and 2025.
   `fee_charged` (2025 only) also catches trips that only pass through the zone; we keep
   it for checks but do not use it as the treatment, because 2024 has no equivalent.
2. **Cleaning rules** (all in `configs/*.yaml` under `cleaning`): valid zones 1–263, pickup
   inside the file's month, duration > 0 and ≤ 180 min, distance > 0, speed 1–80 mph,
   fare ≥ 0. The 1 mph floor and 180 min cap are additions to the proposal's rules.
3. **Duration comes from the timestamps**, not the HVFHV `trip_time` field, so taxis and
   ride-hail are measured the same way.
4. **Months are cleaned one at a time.** Column types drift between TLC months, and a
   failed cloud run can resume from the last finished month.
5. **Local output is plain Parquet.** Iceberg arrives with the cloud pipeline in Phase 4;
   the partition layout (service / year / month) stays the same.

## Phase 2 decisions to review

1. **Target is log(duration).** Errors become relative and the gap reads as a percentage.
   Minute predictions use Duan's smearing factor so they estimate the mean, not the median.
2. **Held-out data is whole days** (20% of days), not random trips, to avoid same-day
   leakage. With one local month that is only about 6 test days; the cloud run has years.
3. **Zone-pair medians are features.** They are computed from training days only. Training
   rows see medians that include their own trip (mild target leakage), but every reported
   metric is on held-out days, where it cannot help.
4. **One model for Uber/Lyft and yellow taxis**, with company as a feature, instead of one
   model per service. Simpler, and the zone-pair medians already differ by pair.
5. **Tuning is off by default locally** (`model.tune: false`); `--set model.tune=true` runs
   TrainValidationSplit over maxDepth × maxIter on a 1% sample.
6. **The 2024 vs 2025 gap here is a first look, not the result.** It compares one month
   with one month and has no confidence interval. Phase 3 adds the 2023→2024 placebo,
   difference-in-differences and intervals.
