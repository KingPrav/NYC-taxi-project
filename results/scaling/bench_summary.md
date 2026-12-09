# Phase 5 scaling runs

Times are EMR step durations in minutes; `cluster_min` is billed cluster time including startup. Cost uses us-east-1 on-demand EC2 + EMR rates.

| label | months | cores | trips | startup_min | clean_min | train_min | score_min | jobs_min | cluster_min | speedup | efficiency | cost_usd | usd_per_million_trips |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| bench-1m-2w | 1 | 2 | 24,737,222 | 4.30 | 2.57 | 3.54 | 2.14 | 8.25 | 17.99 | 1.00 | 1.00 | $0.22 | $0.0087 |
| bench-1m-4w | 1 | 4 | 24,737,222 | 3.84 | 1.94 | 3.10 | 2.10 | 7.14 | 14.88 | 1.16 | 0.58 | $0.30 | $0.0120 |
| bench-6m-2w | 6 | 2 | 139,443,407 | 4.22 | 8.00 | 7.74 | 5.44 | 21.18 | 28.97 | 1.00 | 1.00 | $0.35 | $0.0025 |
| bench-6m-4w | 6 | 4 | 139,443,407 | 3.80 | 7.27 | 5.44 | 3.50 | 16.21 | 23.73 | 1.31 | 0.65 | $0.47 | $0.0034 |
| bench-12m-2w | 12 | 2 | 280,640,168 | 3.81 | 14.87 | 13.04 | 9.04 | 36.95 | 51.75 | 1.00 | 1.00 | $0.62 | $0.0022 |
| bench-12m-4w | 12 | 4 | 280,640,168 | 3.78 | 13.80 | 8.07 | 5.57 | 27.44 | 38.97 | 1.35 | 0.67 | $0.78 | $0.0028 |

Total cost of these runs: $2.74
