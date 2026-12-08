# CRISP: Congestion Relief Impact on Speeds and Patronage

CRISP measures how New York City's congestion toll (in effect since 5 January 2025 for
Manhattan at and below 60th Street) changed the speed and volume of taxi and Uber/Lyft
trips. A model trained only on pre-toll trips predicts how long each 2025 trip *would*
have taken without the toll. The gap between that prediction and the real duration,
checked with difference-in-differences and a placebo year, is the toll's effect.

Built with PySpark 3.5 so the same code runs on a laptop and on Amazon EMR.
The build plan, phase by phase, is in [docs/PHASES.md](docs/PHASES.md).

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
python -m crisp.train --config configs/local.yaml   # median, linear and GBT models
python -m crisp.score --config configs/local.yaml   # travel-time gap per trip
```

### Outputs

- `data/clean/service=<s>/year=<y>/month=<m>/`: cleaned trips with toll labels
  (columns listed in `src/crisp/schema.py`). Re-running a month replaces only that month.
- `results/quality/<service>_<month>.json`: rows read, kept and dropped, how many trips
  each cleaning rule caught, and the share of trips touching the toll zone.
- `models/<name>/`: the GBT and linear pipelines, zone-pair medians, held-out days.
- `results/model/<name>_metrics.json`: RMSE, MAE, R² and MAPE of all three models on
  held-out days, GBT feature importance.
- `data/scored/`: every scored trip with `pred_min`, `gap_min` and `gap_pct`
  (negative = faster than the pre-toll model expected).
- `results/gaps/<name>_summary.csv` and `<name>_zone_hour.csv`: average gap by
  service, month, period and toll status, and by pickup zone and hour.

### How the model works

The target is log(trip minutes); features are pickup and drop-off zone (categorical),
hour, day of week, company, log distance, and the median log duration of the zone pair
(and zone pair × hour) in training. Training uses pre-toll trips only and holds out
whole days, so trips from the same day never appear on both sides. The gap of a trip is
`exp(actual_log − predicted_log) − 1`; group averages use the mean of the log gap, which
is a geometric mean and robust to a few extreme trips.

## Tests

```bash
python -m pytest -q
```

The tests build tiny synthetic TLC files, so they run offline in under a minute.

## Layout

```
configs/            run settings: local.yaml, emr.example.yaml
docs/PHASES.md      build plan and decisions to review
src/crisp/
  config.py         YAML config, --set overrides, month ranges
  spark.py          SparkSession settings shared by laptop and EMR
  schema.py         TLC file names, raw column mapping, clean columns
  storage.py        local / S3 paths and small JSON reports
  zones.py          toll-zone and zone-lookup reference data
  download.py       TLC monthly file downloader
  clean.py          cleaning, toll labels, quality report
  features.py       day-based split, zone-pair medians, feature columns
  train.py          median / linear / GBT models and their metrics
  score.py          travel-time gap per trip and summary tables
  reference/        bundled zone CSVs
tests/              synthetic-data tests
```
