"""Ingestion Lambda for the CRISP pipeline. Two actions, chosen by event["action"]:

plan    Decide which TLC files to fetch and which EMR steps to run. Called first by
        the Step Functions state machine.
          {"mode": "full", "months": ["2023-01..2025-12"], "placebo": true}
              backfill: every month, then clean, train, score, did (+ placebo).
          {"mode": "auto"}   (the monthly EventBridge schedule)
              look at the last few months, fetch any TLC has published that S3 lacks,
              then clean just those, re-score 2024-01..newest and re-run the DiD.
          "jobs": [...] limits a full run to some of clean/train/score/did.
          "config": "emr_smoke.yaml" runs a full run with another uploaded config.
          {"mode": "bench", "months": 6, "cluster": {"core_count": 4}}
              Phase 5 scaling run: clean, train and score the N months ending
              2024-12 (all pre-toll) under model name bench_<N>m_<W>w.
          "cluster": {"core_count": 2, "instance_type": "m5.xlarge"} sizes the EMR
          cluster for any mode (defaults come from the Lambda's environment).
ingest  Stream one TLC file into s3://<bucket>/raw/<service>/<file>.
          {"service": "hvfhv", "month": "2025-03"}
        Skips files already in S3 with the right size, so re-running is cheap.

The file is streamed from the TLC CloudFront URL straight into a multipart upload,
so the ~0.5 GB monthly files never touch Lambda's disk. Standard library + boto3 only
(both ship with the Lambda Python runtime).
"""

from __future__ import annotations

import datetime as dt
import os
import re
import urllib.error
import urllib.request
from typing import Dict, List, Optional

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
# Same as crisp.schema.FILE_PREFIX (tests check they agree).
FILE_PREFIX = {"hvfhv": "fhvhv_tripdata", "yellow": "yellow_tripdata"}
SERVICES = ["hvfhv", "yellow"]
JOBS = ["clean", "train", "score", "did"]
HEADERS = {"User-Agent": "crisp-course-project-downloader"}
FIRST_SCORED_MONTH = "2024-01"   # start of the "before" period in configs/emr.yaml
BENCH_LAST_MONTH = "2024-12"     # bench windows end here: pre-toll, so train uses every month
MAX_BENCH_MONTHS = 24
# Learner Lab caps concurrent vCPUs, and these are the types the cost table knows.
INSTANCE_TYPES = {"m5.xlarge", "m5.2xlarge"}
MAX_CORE_NODES = 6
_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")

_s3 = None


def s3():
    global _s3
    if _s3 is None:
        import boto3

        _s3 = boto3.client("s3")
    return _s3


def bucket() -> str:
    return os.environ["BUCKET"]


# ---------------------------------------------------------------- months and paths

def next_month(month: str) -> str:
    year, mon = int(month[:4]), int(month[5:7])
    return f"{year + 1}-01" if mon == 12 else f"{year}-{mon + 1:02d}"


def expand_months(items) -> List[str]:
    if isinstance(items, str):
        items = [items]
    out = set()
    for item in items:
        start, _, end = str(item).partition("..")
        end = end or start
        for m in (start, end):
            if not _MONTH.match(m):
                raise ValueError(f"month must be YYYY-MM, got {m!r}")
        current = start
        while current <= end:
            out.add(current)
            current = next_month(current)
    return sorted(out)


def recent_months(today: dt.date, lookback: int) -> List[str]:
    """The `lookback` months before today's month (TLC publishes with a ~2 month lag)."""
    months, year, mon = [], today.year, today.month
    for _ in range(lookback):
        mon -= 1
        if mon == 0:
            year, mon = year - 1, 12
        months.append(f"{year}-{mon:02d}")
    return sorted(months)


def file_name(service: str, month: str) -> str:
    return f"{FILE_PREFIX[service]}_{month}.parquet"


def source_url(service: str, month: str) -> str:
    return f"{TLC_BASE_URL}/{file_name(service, month)}"


def raw_key(service: str, month: str) -> str:
    return f"raw/{service}/{file_name(service, month)}"


# ---------------------------------------------------------------- existence checks

def source_size(url: str) -> Optional[int]:
    """Content length of a TLC file, or None if it is not published (CloudFront 403/404)."""
    request = urllib.request.Request(url, method="HEAD", headers=HEADERS)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return int(response.headers.get("Content-Length", 0)) or None
    except urllib.error.HTTPError as err:
        if err.code in (403, 404):
            return None
        raise


def s3_size(key: str) -> Optional[int]:
    from botocore.exceptions import ClientError

    try:
        return int(s3().head_object(Bucket=bucket(), Key=key)["ContentLength"])
    except ClientError as err:
        if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


# ---------------------------------------------------------------- actions

def spark_step(job: str, config: str, overrides: List[str]) -> Dict:
    code = f"s3://{bucket()}/code"
    args = [
        "spark-submit", "--deploy-mode", "client",
        "--py-files", f"{code}/crisp.zip",
        f"{code}/run_job.py", f"crisp.{job}",
        "--config", f"{code}/configs/{config}",
    ]
    for item in overrides:
        args += ["--set", item]
    return {"name": f"{job} ({config.replace('.yaml', '')})", "args": args}


def previous_month(month: str) -> str:
    year, mon = int(month[:4]), int(month[5:7])
    return f"{year - 1}-12" if mon == 1 else f"{year}-{mon - 1:02d}"


def bench_window(n: int) -> List[str]:
    """The n months ending BENCH_LAST_MONTH, oldest first."""
    if not 1 <= n <= MAX_BENCH_MONTHS:
        raise ValueError(f"bench months must be 1..{MAX_BENCH_MONTHS}, got {n}")
    months = [BENCH_LAST_MONTH]
    while len(months) < n:
        months.append(previous_month(months[-1]))
    return sorted(months)


def cluster_settings(event: Dict) -> Dict:
    """EMR size for this run: event["cluster"] over the Lambda's environment defaults."""
    requested = event.get("cluster") or {}
    core = int(requested.get("core_count", os.environ.get("EMR_CORE_COUNT", 2)))
    instance_type = requested.get("instance_type", os.environ.get("EMR_INSTANCE_TYPE", "m5.xlarge"))
    if not 1 <= core <= MAX_CORE_NODES:
        raise ValueError(f"core_count must be 1..{MAX_CORE_NODES}, got {core}")
    if instance_type not in INSTANCE_TYPES:
        raise ValueError(f"instance_type must be one of {sorted(INSTANCE_TYPES)}, got {instance_type!r}")
    return {"core_count": core, "instance_type": instance_type}


def plan(event: Dict, today: Optional[dt.date] = None) -> Dict:
    mode = event.get("mode", "full")
    services = event.get("services") or SERVICES
    services_arg = f"services=[{','.join(services)}]"
    cluster = cluster_settings(event)
    label = mode

    if mode == "full":
        config = event.get("config", "emr.yaml")
        if not re.match(r"^emr[a-z0-9_]*\.yaml$", config):
            raise ValueError(f"config must be one of the uploaded emr*.yaml files, got {config!r}")
        months = expand_months(event.get("months") or ["2023-01..2025-12"])
        jobs = event.get("jobs") or JOBS
        unknown = set(jobs) - set(JOBS)
        if unknown:
            raise ValueError(f"unknown jobs: {sorted(unknown)}")
        items = [{"service": s, "month": m} for m in months for s in services]
        steps = []
        for job in JOBS:
            if job not in jobs:
                continue
            overrides = [f"months=[{','.join(months)}]", services_arg] if job == "clean" else []
            steps.append(spark_step(job, config, overrides))
        if event.get("placebo"):
            steps += [spark_step(job, "emr_placebo.yaml", []) for job in JOBS[1:] if job in jobs]
    elif mode == "auto":
        today = today or dt.date.today()
        items = [
            {"service": s, "month": m}
            for m in recent_months(today, int(event.get("lookback", 4)))
            for s in services
            if s3_size(raw_key(s, m)) is None and source_size(source_url(s, m)) is not None
        ]
        new_months = sorted({i["month"] for i in items})
        steps = []
        if new_months:
            scored = f"model.score_months=[{FIRST_SCORED_MONTH}..{new_months[-1]}]"
            steps = [
                spark_step("clean", "emr.yaml", [f"months=[{','.join(new_months)}]", services_arg]),
                spark_step("score", "emr.yaml", [scored]),
                spark_step("did", "emr.yaml", [scored]),
            ]
    elif mode == "bench":
        n = int(event.get("months", 1))
        months = bench_window(n)
        label = f"bench-{n}m-{cluster['core_count']}w"
        if cluster["instance_type"] != "m5.xlarge":
            label += "-" + cluster["instance_type"].replace(".", "")
        window = f"[{','.join(months)}]"
        model = [f"model.name={label.replace('-', '_')}", f"model.train_months={window}", f"model.score_months={window}"]
        items = [{"service": s, "month": m} for m in months for s in services]
        steps = [
            spark_step("clean", "emr.yaml", [f"months={window}", services_arg]),
            spark_step("train", "emr.yaml", model),
            spark_step("score", "emr.yaml", model),
        ]
    else:
        raise ValueError(f"mode must be full, auto or bench, got {mode!r}")

    cluster["label"] = label
    return {"mode": mode, "items": items, "steps": steps, "run_emr": bool(steps), "cluster": cluster}


def ingest(event: Dict) -> Dict:
    from boto3.s3.transfer import TransferConfig

    service, month = event["service"], event["month"]
    url, key = source_url(service, month), raw_key(service, month)
    expected = source_size(url)
    result = {"service": service, "month": month, "key": key}
    if expected is None:
        return {**result, "status": "not_published"}
    if s3_size(key) == expected:
        return {**result, "status": "already_in_s3", "bytes": expected}

    request = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(request, timeout=60) as response:
        s3().upload_fileobj(
            response, bucket(), key,
            Config=TransferConfig(multipart_chunksize=64 * 1024 * 1024, max_concurrency=4),
        )
    written = s3_size(key)
    if written != expected:
        raise RuntimeError(f"{key}: wrote {written} bytes, expected {expected}")
    return {**result, "status": "downloaded", "bytes": written}


def handler(event, context=None):
    # The state machine sends its execution input ({"mode": ...}) straight to plan.
    action = event.get("action") or ("plan" if "mode" in event else "ingest")
    if action == "plan":
        return plan(event)
    if action == "ingest":
        return ingest(event)
    raise ValueError(f"unknown action {action!r}")
