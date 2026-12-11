# CRISP build phases

Each phase ends with working code, tests, and a commit, so we can review and change
direction before the next one. Cloud spending starts only in Phase 4.

| Phase | What it delivers | Runs on | Status |
|---|---|---|---|
| 1. Data foundation | Repo layout, config, TLC downloader, cleaning job with named rules, CRZ toll labels, per-month data-quality reports, tests | Laptop | Done |
| 2. Counterfactual model | Pre-toll training set (10% sample, split by day), median baseline, linear fixed-effects baseline, GBTRegressor; RMSE / MAE / R²; scoring 2025 trips into a travel-time gap | Laptop (1 month) | Done |
| 3. Causal checks | 2023→2024 placebo test, event-study difference-in-differences with bootstrap CIs, conformal 80% prediction intervals | Laptop | Done |
| 4. Cloud pipeline | Terraform: S3 + Iceberg, Glue catalog, ingestion Lambda + EventBridge, Step Functions, EMR; full 2023–2025 run in Account A | AWS Account A | Done |
| 5. Scaling and cost | 1 / 6 / 12 months × 2 and 4 workers on EMR; runtime, speedup and cost per run ([bench_summary.md](../results/scaling/bench_summary.md)) | AWS Account A | Done |
| 6. Results | Same-month DiD headline, zone maps, final report figures ([RESULTS.md](RESULTS.md)) | Laptop + EMR (DiD only) | Done |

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

## Phase 3 decisions to review

1. **Treated = trips touching the toll zone, control = all other trips.** Control trips
   can still be affected (spillover: e.g. traffic diverted to the Upper East Side). That
   would bias the DiD towards zero, so the estimate is conservative.
2. **DiD on model gaps, not raw durations.** The gap already adjusts for route, distance,
   hour, day of week and company, so changes in *which* trips people take do not show up
   as speed changes.
3. **Day-clustered bootstrap.** Days are resampled, not trips, because trips on the same
   day share weather and events. With fewer than 20 days on either side the intervals are
   flagged as likely too narrow, which is the case for the local one-month runs: their
   intervals are indicative only; the cloud run (years of days) gives the real ones.
4. **Event study by month.** With several post months, DiD is reported per month and
   pooled. Pre-event months as "leads" (a pre-trend check) come with the multi-month cloud
   run, where there is more than one pre month to compare.
5. **Conformal intervals per service × distance band** (<1, 1–3, 3–7, 7+ miles), 80% by
   default, sized on calibration days (15% of days) and checked on test days.
6. **Placebo = same pipeline shifted back one year**, event on 5 Jan 2024: trained on
   March 2022, before = March 2023, after = March 2024. Configured in
   `configs/placebo_local.yaml`.
7. **Per-trip output is off locally** (`write_trips: false`) to save about 1.3 GB per run;
   the day-level cells keep everything the summaries and DiD need.
8. **The model trains on the year before the "before" period** (revised after the first
   placebo). The first version trained on the before month itself, so only its 6–12
   held-out days could be the baseline. That placebo found a false +2.3% (CI excluding
   zero): a handful of unusual days moved the whole comparison. Now every day of the
   before period is unseen and counts: locally train March 2023, before March 2024, after
   March 2025; in the cloud, train 2023, before 2024, after 2025 (placebo: train 2023 H1,
   before 2023 H2, after 2024). A config test keeps training and scored months apart.
   Local result (31 days each side): main DiD −3.47% [−4.57, −2.25] (Uber/Lyft −4.11%);
   placebo +1.44% [+0.24, +2.66] (Uber/Lyft +1.07% [−0.05, +2.22]). The placebo is now
   inside the ±2% target but not exactly zero: toll-zone trips seem to drift ~1–2% slower
   per year relative to the rest. The cloud run's monthly event study (12 pre months)
   tests that pre-trend directly; if it holds, the toll estimate is net of it.

## Phase 4 decisions to review

1. **Same code locally and on EMR.** Each EMR step runs the same module as the laptop
   (`emr/run_job.py crisp.clean --config s3://.../emr.yaml`), shipped as `crisp.zip`.
   Configs can live in S3 and `extends:` resolves there too.
2. **Iceberg only for the clean table**, behind `paths.clean_table`. It gives atomic
   per-month overwrites, schema tracking and a Glue-catalogued table Athena can query.
   Models, cells and results stay plain files: they are small and rewritten whole.
   Local runs keep Parquet; `tests/test_iceberg.py` checks the Iceberg path locally.
3. **Transient EMR cluster per run**, created and terminated by Step Functions, plus a
   30-minute idle auto-termination as a backstop. No cluster is ever left running.
4. **The Plan Lambda builds the EMR step list.** The state machine stays generic and the
   logic (which months, which jobs, placebo or not) is plain Python with unit tests.
5. **Ingestion streams CloudFront → S3** in a multipart upload, so the 0.5 GB files never
   touch Lambda's disk, and skips files already in S3 with the right size.
6. **Monthly schedule exists but is off** (`enable_monthly_schedule`). In auto mode it
   ingests newly published months, cleans only those and extends the "after" period.
7. **Learner Lab roles are reused** (`LabRole`, `EMR_DefaultRole`, `EMR_EC2_DefaultRole`);
   Terraform creates no IAM. Each account has its own bucket (`crisp-<name>-<account id>`)
   and its own local Terraform state.
8. **Cloud design matches the revised local one:** train on 2023 (3% sample), before =
   all of 2024, after = all of 2025; placebo trains on 2023 H1, before = 2023 H2,
   after = 2024 with the event on 5 January 2024.

## Phase 5 decisions to review

1. **The workload is the real pipeline**, not a synthetic benchmark: clean, train and
   score the N months ending December 2024 (all pre-toll, so training uses them all),
   for N = 1, 6, 18 and 2 vs 4 core m5.xlarge workers. Six runs, about $4–5 in total.
2. **One fresh cluster per run**, so no run benefits from another's cache, and every
   run pays (and reports) its own startup time.
3. **Timings come from EMR**, not from the laptop: step start/end and cluster
   creation/termination from the EMR API, found through the `crisp-run` tag. Cost is
   node-hours × on-demand EC2 + EMR rates, from cluster creation to termination.
4. **Metrics:** minutes per job, speedup and parallel efficiency (2 → 4 workers at the
   same data size), minutes per month of data (data scaling), throughput of the clean
   job and cost per million trips.
5. **Cluster size is a per-run input**, checked by the Plan Lambda (1–6 core nodes,
   m5.xlarge or m5.2xlarge), so a typo cannot launch a cluster that breaks the budget.
6. **The runner is resumable.** It starts cells one at a time (Learner Lab caps
   concurrent vCPUs) and skips completed ones, so an expired lab session costs nothing.
7. **EMR Serverless is not built**: Learner Lab does not list it as supported. If
   Account B allows it, it is a small addition (same zip and entry point).

## Phase 4 results (cloud run, Account A)

- **Data:** 72 TLC files (2023–2025), 843.8M trips read, 803.9M kept (95.3%), cleaned into
  the Iceberg table in 61 cluster-minutes. Yellow-taxi refund rows (negative fares) rose
  from ~2% to ~9.5% of records during 2025; they are dropped, the original trips kept.
- **Model** (train 2023, 93 held-out test days): GBT R²(log) 0.860, RMSE 5.57 min,
  MAPE 20.5%, 26% below the median baseline; 80% intervals cover 80.0%.
- **DiD, full year 2025 vs 2024** (370 / 361 days): all trips −1.90% [−2.44, −1.39],
  Uber/Lyft −2.10% [−2.59, −1.62], yellow −1.93% [−2.52, −1.37].
- **Monthly DiD against pooled 2024 is confounded by seasonality.** The placebo shows the
  same monthly shape in 2024 with no toll (−5% in January to +5% in December), so those
  month-by-month numbers mostly reflect season, not the toll.
- **Same-month DiD (each 2025 month vs the same month of 2024), point estimates:**
  Uber/Lyft −3.6% to −4.0% in January–April, −1% to −2.4% in May–October, about 0 in
  November–December; mean −2.2%. The placebo on the same basis (July–December 2024 vs
  2023) averages −0.2% for Uber/Lyft and +1.0% for yellow, inside the ±2% target.
- **Phase 6** made same-month DiD with bootstrap CIs the headline estimator (below).
- **Cost:** about $3.70 for all of Phase 4 (six clusters, smoke runs included).

## Phase 6 decisions to review

1. **Headline = same-month DiD**: each 2025 month vs the same month of 2024, averaged
   with equal weight per month. Pooled-pre rows stay in the CSV (`basis` column) to show
   the seasonal confound.
2. **The DiD job also saves the day table** (`<model>_days.csv`, ~0.2 MB). Re-estimating
   or plotting needs no cluster: `python -m crisp.did --config ... --days <file>`.
3. **Figures run on the laptop** from `results/` (`python -m crisp.figures`, extra
   `[figures]`: matplotlib + pyshp). Zone maps use the TLC shapefile read with pyshp,
   avoiding the geopandas stack.
4. **The causal forest is not built.** The zone maps cover "where"; per-zone causal
   estimates would need intervals we cannot defend in the time left.

Results: [RESULTS.md](RESULTS.md). Same-month DiD, all trips −2.02% [−2.51, −1.57];
placebo +0.41% [−0.36, +1.16].
