"""Phase 5 scaling experiments: run the bench grid on EMR and report time and cost.

    python -m crisp.bench run    --state-machine <arn> [--months 1 6 18] [--cores 2 4]
    python -m crisp.bench report --bucket <bucket> [--since 2026-12-01]

`run` starts one Step Functions execution per (months, workers) cell, one at a time
(Learner Lab caps concurrent vCPUs). It is safe to restart: completed cells are
skipped, a cell still running is waited for rather than started twice, and network
drops are retried, so a flaky connection or an expired lab session costs nothing. Each execution creates its
own transient cluster: clean, train and score the N months ending 2024-12.

`report` reads EMR's own timeline for every bench cluster (tag crisp-run=bench-...),
prices it with on-demand rates and writes:
  results/scaling/bench_runs.csv    one row per run
  results/scaling/bench_summary.md  speedup, parallel efficiency, cost per run

Needs boto3 and AWS credentials (pip install -e ".[cloud]"). The parsing and the
arithmetic below are plain functions so they are tested offline.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import time
from typing import Dict, Iterable, List, Optional

import pandas as pd

# us-east-1 on-demand, USD per instance-hour: (EC2, EMR uplift).
PRICES = {"m5.xlarge": (0.192, 0.048), "m5.2xlarge": (0.384, 0.096)}
GRID_MONTHS = [1, 6, 18]
GRID_CORES = [2, 4]
JOBS = ["clean", "train", "score"]
BENCH_LAST_MONTH = "2024-12"
_LABEL = re.compile(r"^bench-(\d+)m-(\d+)w(?:-(\w+))?$")


# ---------------------------------------------------------------- labels and windows

def run_label(months: int, cores: int, instance_type: str = "m5.xlarge") -> str:
    """Same label the Plan Lambda puts on the cluster's crisp-run tag."""
    label = f"bench-{months}m-{cores}w"
    if instance_type != "m5.xlarge":
        label += "-" + instance_type.replace(".", "")
    return label


def parse_label(label: str) -> Optional[Dict]:
    match = _LABEL.match(label or "")
    if not match:
        return None
    months, cores, suffix = match.groups()
    instance_type = "m5.xlarge"
    if suffix:
        instance_type = next((t for t in PRICES if t.replace(".", "") == suffix), suffix)
    return {"months": int(months), "cores": int(cores), "instance_type": instance_type}


def bench_window(n: int) -> List[str]:
    year, mon = int(BENCH_LAST_MONTH[:4]), int(BENCH_LAST_MONTH[5:7])
    out = []
    for _ in range(n):
        out.append(f"{year}-{mon:02d}")
        year, mon = (year - 1, 12) if mon == 1 else (year, mon - 1)
    return sorted(out)


# ---------------------------------------------------------------- one cluster -> one row

def _minutes(start, end) -> Optional[float]:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds() / 60.0, 2)


def cluster_record(cluster: Dict, groups: List[Dict], steps: List[Dict]) -> Optional[Dict]:
    """Turn boto3 describe_cluster / list_instance_groups / list_steps output into a row.
    Returns None for clusters that are not bench runs."""
    tags = {t["Key"]: t["Value"] for t in cluster.get("Tags", [])}
    spec = parse_label(tags.get("crisp-run", ""))
    if spec is None:
        return None
    timeline = cluster["Status"]["Timeline"]
    created, ready, ended = timeline.get("CreationDateTime"), timeline.get("ReadyDateTime"), timeline.get("EndDateTime")

    hourly, nodes = 0.0, 0
    for group in groups:
        count = int(group.get("RequestedInstanceCount") or group.get("RunningInstanceCount") or 0)
        ec2, emr = PRICES.get(group["InstanceType"], (float("nan"), float("nan")))
        hourly += count * (ec2 + emr)
        nodes += count

    row = {
        "label": tags["crisp-run"],
        "cluster_id": cluster["Id"],
        "months": spec["months"],
        "cores": spec["cores"],
        "instance_type": spec["instance_type"],
        "nodes": nodes,
        "created": created.isoformat() if created else None,
        "startup_min": _minutes(created, ready),
        "cluster_min": _minutes(created, ended),
        "hourly_usd": round(hourly, 4),
    }
    states = {}
    for step in steps:
        job = step["Name"].split(" ")[0]
        if job not in JOBS:
            continue
        st = step["Status"]
        states[job] = st["State"]
        row[f"{job}_min"] = _minutes(st.get("Timeline", {}).get("StartDateTime"), st.get("Timeline", {}).get("EndDateTime"))
    row["completed"] = all(states.get(j) == "COMPLETED" for j in JOBS)
    row["jobs_min"] = round(sum(row.get(f"{j}_min") or 0.0 for j in JOBS), 2)
    row["cost_usd"] = round(hourly * (row["cluster_min"] or 0.0) / 60.0, 3)
    return row


def summarize(rows: Iterable[Dict], trips_by_month: Optional[Dict[str, int]] = None) -> pd.DataFrame:
    """Latest completed run per label, with throughput, speedup and efficiency.

    speedup    = jobs time on the fewest workers / jobs time here (same months)
    efficiency = speedup / (workers here / fewest workers); 1.0 is perfect scaling
    """
    df = pd.DataFrame([r for r in rows if r.get("completed")])
    if df.empty:
        return df
    df = df.sort_values("created").groupby("label", as_index=False).last()
    trips_by_month = trips_by_month or {}
    df["trips"] = [sum(trips_by_month.get(m, 0) for m in bench_window(n)) or None for n in df["months"]]
    df["trips_per_sec_clean"] = df["trips"] / (df["clean_min"] * 60.0)
    df["usd_per_million_trips"] = df["cost_usd"] / (df["trips"] / 1e6)
    df["min_per_month"] = df["jobs_min"] / df["months"]

    df["speedup"], df["efficiency"] = float("nan"), float("nan")
    for (_, _), group in df.groupby(["months", "instance_type"]):
        base = group.loc[group["cores"].idxmin()]
        speedup = base["jobs_min"] / group["jobs_min"]
        df.loc[group.index, "speedup"] = speedup
        df.loc[group.index, "efficiency"] = speedup / (group["cores"] / base["cores"])
    return df.sort_values(["instance_type", "months", "cores"]).reset_index(drop=True)


def to_markdown(df: pd.DataFrame) -> str:
    cols = ["label", "months", "cores", "trips", "startup_min", "clean_min", "train_min", "score_min",
            "jobs_min", "cluster_min", "speedup", "efficiency", "cost_usd", "usd_per_million_trips"]
    header = "| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n"
    lines = []
    for _, r in df.iterrows():
        cells = []
        for c in cols:
            v = r.get(c)
            if v is None or (isinstance(v, float) and v != v):
                cells.append("")
            elif c == "trips":
                cells.append(f"{int(v):,}")
            elif c == "cost_usd":
                cells.append(f"${v:.2f}")
            elif c == "usd_per_million_trips":
                cells.append(f"${v:.4f}")
            elif isinstance(v, float):
                cells.append(f"{v:.2f}")
            else:
                cells.append(str(v))
        lines.append("| " + " | ".join(cells) + " |")
    total = df["cost_usd"].sum() if "cost_usd" in df else 0.0
    return (
        "# Phase 5 scaling runs\n\n"
        "Times are EMR step durations in minutes; `cluster_min` is billed cluster time "
        "including startup. Cost uses us-east-1 on-demand EC2 + EMR rates.\n\n"
        + header + "\n".join(lines) + f"\n\nTotal cost of these runs: ${total:.2f}\n"
    )


# ---------------------------------------------------------------- AWS calls (boto3)

def collect(since: dt.datetime, region: Optional[str] = None) -> List[Dict]:
    import boto3

    emr = boto3.client("emr", region_name=region)
    rows = []
    paginator = emr.get_paginator("list_clusters")
    for page in paginator.paginate(CreatedAfter=since, ClusterStates=["TERMINATED", "TERMINATED_WITH_ERRORS"]):
        for summary in page["Clusters"]:
            if not summary["Name"].startswith("crisp-") or "-bench-" not in summary["Name"]:
                continue
            cluster = emr.describe_cluster(ClusterId=summary["Id"])["Cluster"]
            groups = emr.list_instance_groups(ClusterId=summary["Id"])["InstanceGroups"]
            steps = emr.list_steps(ClusterId=summary["Id"])["Steps"]
            row = cluster_record(cluster, groups, steps)
            if row:
                rows.append(row)
    return rows


def trips_from_quality(bucket: str, months: Iterable[str], region: Optional[str] = None) -> Dict[str, int]:
    """Raw trips per month (all services) from the clean job's quality reports in S3."""
    import boto3

    s3 = boto3.client("s3", region_name=region)
    out = {}
    for month in sorted(set(months)):
        total = 0
        for service in ("hvfhv", "yellow"):
            try:
                body = s3.get_object(Bucket=bucket, Key=f"results/quality/{service}_{month}.json")["Body"].read()
                total += int(json.loads(body)["rows_raw"])
            except s3.exceptions.NoSuchKey:
                pass
        out[month] = total
    return out


# Network errors worth waiting out: a dropped Wi-Fi connection must not end the runner.
TRANSIENT_CODES = {"ThrottlingException", "Throttling", "ServiceUnavailable", "InternalServerError", "RequestTimeout"}


def is_transient(err: Exception) -> bool:
    """True for network drops and AWS throttling; False for real errors such as an
    expired Learner Lab session (ExpiredTokenException), which retrying cannot fix."""
    try:
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:  # tests run without boto3
        return isinstance(err, (ConnectionError, TimeoutError))
    if isinstance(err, ClientError):
        return err.response.get("Error", {}).get("Code") in TRANSIENT_CODES
    return isinstance(err, (BotoCoreError, ConnectionError, TimeoutError))


def with_retries(call, *, attempts: int = 12, base_seconds: float = 15.0, max_seconds: float = 300.0, sleep=time.sleep):
    """Run call(), retrying transient failures with capped exponential backoff
    (15 s, 30 s, ... up to 5 min; about 40 minutes in total before giving up)."""
    for attempt in range(attempts):
        try:
            return call()
        except Exception as err:  # noqa: BLE001 - filtered by is_transient
            if not is_transient(err) or attempt == attempts - 1:
                raise
            wait = min(base_seconds * 2 ** attempt, max_seconds)
            print(f"[retry] {type(err).__name__}: {err}; trying again in {wait:.0f}s")
            sleep(wait)


def label_of_execution(name: str) -> str:
    """Execution names are <label>-<YYYYmmdd-HHMMSS>; strip the timestamp."""
    return re.sub(r"-\d{8}-\d{6}$", "", name)


def running_executions(sfn, state_machine: str, sleep=time.sleep) -> List[Dict]:
    out, token = [], None
    while True:
        kwargs = {"stateMachineArn": state_machine, "statusFilter": "RUNNING"}
        if token:
            kwargs["nextToken"] = token
        page = with_retries(lambda: sfn.list_executions(**kwargs), sleep=sleep)
        out += page.get("executions", [])
        token = page.get("nextToken")
        if not token:
            return out


def wait_for(sfn, arn: str, poll_seconds: int, sleep=time.sleep) -> str:
    while True:
        status = with_retries(lambda: sfn.describe_execution(executionArn=arn)["status"], sleep=sleep)
        if status != "RUNNING":
            return status
        sleep(poll_seconds)


def run_cells(sfn, state_machine: str, cells: List[tuple], done: set, poll_seconds: int = 60,
              sleep=time.sleep, now=dt.datetime.utcnow) -> None:
    """Run (months, cores) cells one at a time.

    Safe to restart at any point: completed cells are skipped, and a cell whose
    execution is still running (the runner lost its connection) is waited for, not
    started again. Any other running execution is also waited out first, so two
    clusters never run at once (Learner Lab caps concurrent vCPUs).
    """
    for n, w in cells:
        label = run_label(n, w)
        if label in done:
            print(f"[skip] {label}: already completed")
            continue

        arn = None
        for execution in running_executions(sfn, state_machine, sleep):
            if label_of_execution(execution["name"]) == label:
                arn = execution["executionArn"]
                print(f"[resume] {label}: already running, waiting for {arn}")
            else:
                print(f"[wait] {execution['name']} is running; one cluster at a time")
                wait_for(sfn, execution["executionArn"], poll_seconds, sleep)

        if arn is None:
            payload = {"mode": "bench", "months": n, "cluster": {"core_count": w}}
            name = f"{label}-{now():%Y%m%d-%H%M%S}"
            # Not retried blindly: a start that reached AWS before the connection
            # dropped would otherwise launch a second cluster. A unique name per
            # attempt plus the RUNNING check above covers a restart instead.
            arn = sfn.start_execution(stateMachineArn=state_machine, name=name, input=json.dumps(payload))["executionArn"]
            print(f"[start] {label}: {arn}")

        started = time.time()
        status = wait_for(sfn, arn, poll_seconds, sleep)
        print(f"[{status.lower()}] {label} after {(time.time() - started) / 60:.1f} min")
        if status != "SUCCEEDED":
            raise SystemExit(f"{label} ended {status}; fix it and re-run (completed cells are skipped)")
        done.add(label)


def run_grid(state_machine: str, months: List[int], cores: List[int], since: dt.datetime,
             region: Optional[str] = None, poll_seconds: int = 60) -> None:
    import boto3
    from botocore.config import Config

    sfn = boto3.client("stepfunctions", region_name=region, config=Config(retries={"mode": "adaptive", "max_attempts": 10}))
    done = {r["label"] for r in with_retries(lambda: collect(since, region)) if r["completed"]}
    cells = [(n, w) for n in months for w in cores]
    try:
        run_cells(sfn, state_machine, cells, done, poll_seconds)
    except Exception as err:  # noqa: BLE001
        if "ExpiredToken" in str(err) or "ExpiredToken" in type(err).__name__:
            raise SystemExit("Learner Lab credentials expired. Start a new session, update ~/.aws/credentials "
                             "and run the same command again: finished and running cells are picked up.")
        raise


# ---------------------------------------------------------------- CLI

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Phase 5 scaling experiments on EMR.")
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    parser.add_argument("--since", default="2026-01-01", help="only clusters created after this date (YYYY-MM-DD)")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run", help="start the grid, one execution at a time")
    run.add_argument("--state-machine", required=True, help="terraform output -raw state_machine_arn")
    run.add_argument("--months", type=int, nargs="+", default=GRID_MONTHS)
    run.add_argument("--cores", type=int, nargs="+", default=GRID_CORES)
    report = sub.add_parser("report", help="collect timings and cost into results/scaling/")
    report.add_argument("--bucket", required=True, help="terraform output -raw bucket")
    report.add_argument("--out", default="results/scaling")
    args = parser.parse_args(argv)
    since = dt.datetime.strptime(args.since, "%Y-%m-%d")

    if args.command == "run":
        run_grid(args.state_machine, args.months, args.cores, since, args.region)
        return 0

    rows = collect(since, args.region)
    months = {m for r in rows for m in bench_window(r["months"])}
    df = summarize(rows, trips_from_quality(args.bucket, months, args.region))
    os.makedirs(args.out, exist_ok=True)
    pd.DataFrame(rows).to_csv(os.path.join(args.out, "bench_clusters_raw.csv"), index=False)
    df.to_csv(os.path.join(args.out, "bench_runs.csv"), index=False)
    with open(os.path.join(args.out, "bench_summary.md"), "w") as f:
        f.write(to_markdown(df))
    print(to_markdown(df))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
