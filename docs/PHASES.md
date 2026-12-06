# CRISP build phases

Each phase ends with working code, tests, and a commit, so we can review and change
direction before the next one. Cloud spending starts only in Phase 4.

| Phase | What it delivers | Runs on | Status |
|---|---|---|---|
| 1. Data foundation | Repo layout, config, TLC downloader, cleaning job with named rules, CRZ toll labels, per-month data-quality reports, tests | Laptop | **In review** |
| 2. Counterfactual model | Pre-toll training set (10% sample, split by day), median baseline, linear fixed-effects baseline, GBTRegressor; RMSE / MAE / R²; scoring 2025 trips into a travel-time gap | Laptop (1 month) | Planned |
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
