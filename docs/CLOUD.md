# Cloud pipeline (Phase 4)

Everything in AWS is created by Terraform in `infra/terraform/`, in one Learner Lab
account at a time. Account A runs the analysis; Account B (Phase 5) runs the scaling
experiments with the same code and a different `name`.

```
EventBridge (monthly, off by default) ─┐
you: aws stepfunctions start-execution ┴─> Step Functions "crisp-<name>-pipeline"
   1. Plan            Lambda: which TLC files, which EMR steps
   2. Ingest          Lambda × N (6 at a time): TLC CloudFront -> s3://<bucket>/raw/
   3. CreateCluster   transient EMR 7.5 (Spark 3.5, Iceberg), 1 primary + 2 core m5.xlarge
   4. RunSteps        clean -> train -> score -> did (-> placebo train/score/did)
                      clean writes the Iceberg table glue.<db>.trips (Glue catalog)
   5. Terminate       cluster is shut down on success *and* on failure
```

Outputs land in the same bucket: `results/` (metrics, gaps, DiD CSVs), `models/`,
`scored/` (day-level cells), `warehouse/` (Iceberg), `logs/emr/` (kept 14 days).

## Learner Lab constraints this design follows

- **No IAM role creation.** Lambda, Step Functions and EventBridge use the lab's
  `LabRole`; EMR uses `EMR_DefaultRole` and `EMR_EC2_DefaultRole`. All are variables.
- **Credentials expire with the lab session.** Re-copy them from *AWS Details* each
  session. Never commit them or share them between accounts (`.aws/`, `*.tfvars` and
  Terraform state are git-ignored).
- **Region us-east-1, small instance types.** m5.xlarge in us-east-1a by default.
- **Budget guards.** The cluster is transient (created per run, terminated by the state
  machine), has a 30-minute idle auto-termination as a backstop, and the monthly
  schedule is disabled unless `enable_monthly_schedule = true`.

## Deploy (once per account)

Prerequisites: Terraform ≥ 1.5 and the AWS CLI, Learner Lab started, credentials from
*AWS Details* pasted into `~/.aws/credentials` (profile `default`).

```bash
./scripts/package.sh                       # builds dist/crisp.zip
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # set name = "pe" (Account A) or "as" (Account B)
terraform init
terraform plan
terraform apply
```

## Run

Start with a cheap smoke run (ingest two months, clean only, ~10 minutes of EMR):

```bash
aws stepfunctions start-execution --state-machine-arn "$(terraform output -raw state_machine_arn)" \
  --input '{"mode":"full","months":["2024-03","2025-03"],"jobs":["clean"]}'
```

Then the full run: backfill 2023-01..2025-12, clean, train on 2023, score 2024-2025,
DiD, plus the placebo (`terraform output start_full_run` prints the command):

```bash
aws stepfunctions start-execution --state-machine-arn "$(terraform output -raw state_machine_arn)" \
  --input '{"mode":"full","months":["2023-01..2025-12"],"placebo":true}'
```

Watch it in the Step Functions console (each EMR step links to its logs). Fetch results:

```bash
aws s3 sync "s3://$(terraform output -raw bucket)/results/" results/
```

`"jobs": ["train","score","did"]` re-runs the model without re-cleaning. Files already
in S3 are never downloaded twice.

### Monthly mode

`{"mode":"auto"}` (what the schedule sends) checks the last four months, ingests any
TLC has published that S3 lacks, cleans only those, re-scores 2024-01 through the newest
month and re-runs the DiD. With nothing new, it stops before creating a cluster.

## Cost estimate (us-east-1 on-demand)

| Item | Rate | Full run |
|---|---|---|
| EMR, 3 × m5.xlarge | $0.192 EC2 + $0.048 EMR per node-hour = $0.72/hour | ~3–4 h → **$2–3** |
| Lambda ingest, 72 files | ~1 min each at 1 GB | < $0.10 |
| S3, ~45 GB (raw + Iceberg + outputs) | $0.023 / GB-month | ~$1 / month |
| Step Functions, Glue catalog, EventBridge | free tier | ~$0 |

A smoke run costs about $0.30. Re-running the model only (no clean) is about $1.

## Tear down

```bash
cd infra/terraform && terraform destroy     # also empties the bucket
```

Copy `results/` out first. Run this at the end of the course, or whenever an account
is not in use, to stop the S3 charge.

## Troubleshooting

- **CreateCluster fails with an access error:** the lab may name the instance profile
  differently. Check IAM → Roles and set `emr_instance_profile` / `emr_service_role`.
- **Instance type not available in the AZ:** set `availability_zone` (e.g. us-east-1b).
- **A step fails:** the execution stops, the cluster is terminated, and the step's
  stderr is under `logs/emr/<cluster id>/steps/<step id>/`. Fix, `package.sh`,
  `terraform apply`, and re-run with `"jobs"` starting at the failed job.
