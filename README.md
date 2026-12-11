# CRISP: Congestion Relief Impact on Speeds and Patronage

CRISP measures how New York City's congestion toll (in effect since 5 January 2025 for
Manhattan at and below 60th Street) changed the speed and volume of taxi and Uber/Lyft
trips. A model trained only on pre-toll trips predicts how long each 2025 trip *would*
have taken without the toll. The gap between that prediction and the real duration,
checked with difference-in-differences and a placebo year, is the toll's effect.

Built with PySpark 3.5 so the same code runs on a laptop and on Amazon EMR.
The build plan, phase by phase, is in [docs/PHASES.md](docs/PHASES.md); the findings are in
[docs/RESULTS.md](docs/RESULTS.md).

## Data

| Source | Use |
|---|---|
| [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Monthly Parquet files: Uber/Lyft (`fhvhv_tripdata_YYYY-MM`) and yellow taxi (`yellow_tripdata_YYYY-MM`). About 20M and 3.5M trips per month. |
| TLC taxi zone lookup | `src/crisp/reference/taxi_zone_lookup.csv` (265 zones) |
| [MTA CBD Taxi Zones](https://data.ny.gov/api/views/yfdc-w5jh) | `src/crisp/reference/crz_zones.csv`: the 38 zones inside the toll area |

Trip data is downloaded, never committed. Both reference tables are small and ship
with the code.

## Setup

Spark 3.5 needs Java 17 and Python ≤ 3.11, so use the project's conda environment
rather than the system Python.

```bash
conda env create -f environment.yml
conda activate crisp
pip install -e .
```

## Running on a laptop

`configs/local.yaml` uses March 2024 (before the toll) and March 2025 (after).

```bash
python -m crisp.download --config configs/local.yaml      # about 1.1 GB
python -m crisp.clean --config configs/local.yaml
```

While writing code, work on a 10% sample:

```bash
python -m crisp.clean --config configs/local.yaml --set sample_fraction=0.1
```

Any config value can be overridden with `--set key=value`; dotted keys reach nested
values, for example `--set cleaning.max_speed_mph=70` or `--set months=[2023-01..2023-06]`.

Then train the pre-toll model and score trips:

```bash
python -m crisp.train --config configs/local.yaml   # median, linear and GBT models + 80% intervals
python -m crisp.score --config configs/local.yaml   # travel-time gap for every trip
python -m crisp.did   --config configs/local.yaml   # difference-in-differences with bootstrap CIs
```

The main run trains on March 2023, then compares all of March 2024 ("before") with March
2025 ("after"). The placebo test runs the same three commands with
`configs/placebo_local.yaml`: it trains on March 2022, compares March 2023 with March 2024,
and pretends the toll started on 5 January 2024, a year with no toll, so its DiD should be
close to zero. It needs March 2022 data first:

```bash
python -m crisp.download --config configs/placebo_local.yaml
python -m crisp.clean    --config configs/placebo_local.yaml
```

A config can start with `extends: other.yaml` and list only what differs.

### Outputs

- `data/clean/service=<s>/year=<y>/month=<m>/`: cleaned trips with toll labels
  (columns listed in `src/crisp/schema.py`). Re-running a month replaces only that month.
- `results/quality/<service>_<month>.json`: rows read, kept and dropped, how many trips
  each cleaning rule caught, and the share of trips touching the toll zone.
- `models/<name>/`: the GBT and linear pipelines, zone-pair medians, held-out days.
- `results/model/<name>_metrics.json`: RMSE, MAE, R² and MAPE of all three models on
  held-out days, GBT feature importance.
- `data/scored/<name>/cells/`: day-level sums of the scored trips (by service, date,
  period, toll status, pickup zone and hour). All summaries and the DiD come from these.
  Set `model.write_trips: true` to also keep every scored trip (about 1.3 GB a month pair).
- `results/gaps/<name>_summary.csv` and `<name>_zone_hour.csv`: average gap by
  service, month, period and toll status, and by pickup zone and hour, plus the share of
  trips faster than their 80% prediction interval (about 10% when nothing changed).
- `results/did/<name>_did.csv`: DiD estimate, 95% CI, p-value, and the four group gaps.
- `results/figures/`: report figures and zone maps (`python -m crisp.figures`).
- `results/screenshots/`: Spark History Server views (apps, jobs, stages, executors)
  of the main EMR run.

### How the model works

The target is log(trip minutes); features are pickup and drop-off zone (categorical),
hour, day of week, company, log distance, and the median log duration of the zone pair
(and zone pair × hour) in training. Training uses pre-toll trips only and holds out
whole days, so trips from the same day never appear on both sides. The gap of a trip is
`exp(actual_log − predicted_log) − 1`; group averages use the mean of the log gap, which
is a geometric mean and robust to a few extreme trips.

Prediction intervals are split-conformal: residual quantiles on calibration days (held
out from training) per service × distance band give each trip an 80% range, checked on
separate test days. DiD compares the gap of toll-zone trips with all other trips before
and after the event; its confidence intervals resample whole days.

## Running in AWS

The same jobs run on a transient EMR cluster, orchestrated by Step Functions, with the
clean table in Iceberg (Glue catalog) and ingestion by Lambda. Terraform in
`infra/terraform/` builds it in a Learner Lab account. See [docs/CLOUD.md](docs/CLOUD.md)
for deployment, run commands and cost, and for the Phase 5 scaling experiments
(`python -m crisp.bench`).

## Tests

```bash
python -m pytest -q
CRISP_ICEBERG_TEST=1 python -m pytest -q tests/test_iceberg.py   # Iceberg path; downloads the jar once
```

The tests build tiny synthetic TLC files, so they run offline in under a minute.

## Layout

```
configs/            run settings: local.yaml, placebo_local.yaml, emr.yaml (Terraform template), emr_placebo.yaml
docs/PHASES.md      build plan and decisions to review
docs/CLOUD.md       AWS deployment, runs and cost
emr/                EMR step entry point and bootstrap action
infra/lambda/       ingestion Lambda (plan runs, stream TLC files into S3)
infra/terraform/    S3, Glue, Lambda, EventBridge, Step Functions (EMR is created per run)
scripts/package.sh  builds dist/crisp.zip for spark-submit
src/crisp/
  config.py         YAML config, --set overrides, month ranges
  spark.py          SparkSession settings shared by laptop and EMR
  schema.py         TLC file names, raw column mapping, clean columns
  storage.py        local / S3 paths, clean table (Parquet or Iceberg), small reports
  zones.py          toll-zone and zone-lookup reference data
  download.py       TLC monthly file downloader
  clean.py          cleaning, toll labels, quality report
  features.py       day-based split, zone-pair medians, feature columns
  train.py          median / linear / GBT models and their metrics
  conformal.py      split-conformal 80% prediction intervals
  score.py          travel-time gap per trip, day-level cells, summary tables
  did.py            difference-in-differences with day-clustered bootstrap
  bench.py          Phase 5: run the EMR scaling grid, report time and cost
  figures.py        report figures and zone maps from results/ (laptop, no Spark)
  reference/        bundled zone CSVs
tests/              synthetic-data tests
```
