"""Phase 5: bench planning (Lambda) and the time/cost report, with boto3-shaped fixtures."""

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

from crisp import bench
from crisp.config import load_config

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
def lam(monkeypatch):
    spec = importlib.util.spec_from_file_location("ingest", ROOT / "infra/lambda/ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("BUCKET", "crisp-test-bucket")
    monkeypatch.delenv("EMR_CORE_COUNT", raising=False)
    return module


def overrides(step):
    args = step["args"]
    return [args[i + 1] for i, a in enumerate(args) if a == "--set"]


def test_bench_plan_cleans_trains_and_scores_the_window(lam):
    out = lam.plan({"mode": "bench", "months": 6, "cluster": {"core_count": 4}})
    assert out["cluster"] == {"core_count": 4, "instance_type": "m5.xlarge", "label": "bench-6m-4w"}
    assert [s["name"] for s in out["steps"]] == ["clean (emr)", "train (emr)", "score (emr)"]
    assert len(out["items"]) == 6 * 2
    cfg = load_config(str(ROOT / "configs/emr.yaml"), overrides(out["steps"][1]))
    assert cfg["model"]["name"] == "bench_6m_4w"
    assert cfg["model"]["train_months"] == bench.bench_window(6) == ["2024-07", "2024-08", "2024-09", "2024-10", "2024-11", "2024-12"]
    assert cfg["model"]["score_months"] == cfg["model"]["train_months"]


@pytest.mark.parametrize("n,w,itype", [(1, 2, "m5.xlarge"), (18, 4, "m5.xlarge"), (6, 2, "m5.2xlarge")])
def test_report_labels_match_the_lambda(lam, n, w, itype):
    out = lam.plan({"mode": "bench", "months": n, "cluster": {"core_count": w, "instance_type": itype}})
    assert out["cluster"]["label"] == bench.run_label(n, w, itype)
    assert bench.parse_label(out["cluster"]["label"]) == {"months": n, "cores": w, "instance_type": itype}
    assert lam.bench_window(n) == bench.bench_window(n)


def test_eighteen_months_reach_back_to_july_2023():
    assert bench.bench_window(18)[0] == "2023-07"


def test_default_cluster_comes_from_the_environment(lam, monkeypatch):
    monkeypatch.setenv("EMR_CORE_COUNT", "3")
    assert lam.plan({"mode": "full", "months": ["2024-01"]})["cluster"]["core_count"] == 3


@pytest.mark.parametrize("cluster", [{"core_count": 0}, {"core_count": 20}, {"instance_type": "p4d.24xlarge"}])
def test_oversized_or_unknown_clusters_are_refused(lam, cluster):
    with pytest.raises(ValueError):
        lam.plan({"mode": "bench", "months": 1, "cluster": cluster})


T0 = dt.datetime(2026, 12, 10, 12, 0, tzinfo=dt.timezone.utc)


def fake_cluster(label, cores, clean, train, score, startup=8, tail=2, state="COMPLETED", start=T0):
    """boto3-shaped describe_cluster, list_instance_groups and list_steps output."""
    t = start + dt.timedelta(minutes=startup)
    steps = []
    for job, minutes in (("clean", clean), ("train", train), ("score", score)):
        steps.append({"Name": f"{job} (emr)", "Status": {"State": state if job == "score" else "COMPLETED",
                      "Timeline": {"StartDateTime": t, "EndDateTime": t + dt.timedelta(minutes=minutes)}}})
        t += dt.timedelta(minutes=minutes)
    cluster = {"Id": f"j-{label}", "Tags": [{"Key": "crisp-run", "Value": label}],
               "Status": {"Timeline": {"CreationDateTime": start, "ReadyDateTime": start + dt.timedelta(minutes=startup),
                                       "EndDateTime": t + dt.timedelta(minutes=tail)}}}
    groups = [{"InstanceType": "m5.xlarge", "RequestedInstanceCount": 1},
              {"InstanceType": "m5.xlarge", "RequestedInstanceCount": cores}]
    return cluster, groups, steps[::-1]   # EMR lists newest step first


def test_cluster_record_times_and_prices_a_run():
    row = bench.cluster_record(*fake_cluster("bench-6m-2w", 2, clean=30, train=10, score=20))
    assert row["nodes"] == 3 and row["hourly_usd"] == pytest.approx(0.72)
    assert (row["startup_min"], row["clean_min"], row["jobs_min"], row["cluster_min"]) == (8, 30, 60, 70)
    assert row["cost_usd"] == pytest.approx(0.72 * 70 / 60, abs=1e-3)
    assert row["completed"] is True


def test_non_bench_clusters_are_ignored():
    cluster, groups, steps = fake_cluster("full", 2, 1, 1, 1)
    assert bench.cluster_record(cluster, groups, steps) is None


def test_summary_computes_speedup_efficiency_and_unit_cost():
    rows = [
        bench.cluster_record(*fake_cluster("bench-6m-2w", 2, clean=40, train=10, score=30)),        # 80 min
        bench.cluster_record(*fake_cluster("bench-6m-4w", 4, clean=20, train=8, score=12)),         # 40 min
        bench.cluster_record(*fake_cluster("bench-1m-2w", 2, clean=8, train=4, score=4)),
        bench.cluster_record(*fake_cluster("bench-1m-4w", 4, 1, 1, 1, state="FAILED")),            # not completed
        # an older, slower attempt of the same cell is superseded by the newer one
        bench.cluster_record(*fake_cluster("bench-6m-4w", 4, 60, 60, 60, start=T0 - dt.timedelta(days=1))),
    ]
    trips = {m: 25_000_000 for m in bench.bench_window(6)}
    df = bench.summarize(rows, trips).set_index("label")
    assert list(df.index) == ["bench-1m-2w", "bench-6m-2w", "bench-6m-4w"]
    assert df.loc["bench-6m-4w", "speedup"] == pytest.approx(2.0)
    assert df.loc["bench-6m-4w", "efficiency"] == pytest.approx(1.0)
    assert df.loc["bench-6m-2w", "speedup"] == pytest.approx(1.0)
    assert df.loc["bench-6m-2w", "trips"] == 150_000_000
    assert df.loc["bench-6m-2w", "trips_per_sec_clean"] == pytest.approx(150e6 / 2400)
    assert df.loc["bench-6m-2w", "usd_per_million_trips"] == pytest.approx(df.loc["bench-6m-2w", "cost_usd"] / 150)
    md = bench.to_markdown(df.reset_index())
    assert "bench-6m-4w" in md and "Total cost" in md


def test_summary_of_nothing_is_empty():
    assert bench.summarize([]).empty


# ---------------------------------------------------------------- runner restarts

class FakeSfn:
    """Step Functions double: executions finish after `polls` status checks; any
    call listed in `drop` raises a network error the first time it is made."""

    def __init__(self, running=(), polls=2, final="SUCCEEDED", drop=()):
        self.executions = {}
        self.started = []
        self.final, self.polls, self.drop = final, polls, set(drop)
        for name in running:
            self.executions[f"arn:{name}"] = {"name": name, "left": polls}

    def _maybe_drop(self, call):
        if call in self.drop:
            self.drop.discard(call)
            raise ConnectionError("Wi-Fi dropped")

    def list_executions(self, stateMachineArn, statusFilter, nextToken=None):
        self._maybe_drop("list")
        return {"executions": [{"name": e["name"], "executionArn": arn}
                               for arn, e in self.executions.items() if e["left"] > 0]}

    def describe_execution(self, executionArn):
        self._maybe_drop("describe")
        e = self.executions[executionArn]
        if e["left"] > 0:
            e["left"] -= 1
            return {"status": "RUNNING"}
        return {"status": self.final}

    def start_execution(self, stateMachineArn, name, input):
        self.started.append(name)
        self.executions[f"arn:{name}"] = {"name": name, "left": self.polls}
        return {"executionArn": f"arn:{name}"}


def run(sfn, cells, done=None):
    clock = iter(dt.datetime(2026, 12, 10, 12, i) for i in range(100))
    done = set() if done is None else done
    bench.run_cells(sfn, "arn:sm", cells, done, poll_seconds=0, sleep=lambda s: None, now=lambda: next(clock))
    return done


def test_runner_starts_each_cell_once_and_skips_finished_ones():
    sfn = FakeSfn()
    done = run(sfn, [(1, 2), (1, 4), (6, 2)], done={"bench-1m-4w"})
    assert [bench.label_of_execution(n) for n in sfn.started] == ["bench-1m-2w", "bench-6m-2w"]
    assert done == {"bench-1m-2w", "bench-1m-4w", "bench-6m-2w"}


def test_restarted_runner_waits_for_a_cell_still_running_instead_of_starting_it_again():
    sfn = FakeSfn(running=["bench-6m-4w-20261210-090000"])
    done = run(sfn, [(6, 4), (18, 2)])
    assert [bench.label_of_execution(n) for n in sfn.started] == ["bench-18m-2w"]   # 6m-4w never restarted
    assert "bench-6m-4w" in done


def test_another_running_execution_is_waited_out_before_starting():
    sfn = FakeSfn(running=["full-20261210-080000"])
    run(sfn, [(1, 2)])
    assert sfn.executions["arn:full-20261210-080000"]["left"] == 0   # finished before the new start
    assert len(sfn.started) == 1


def test_network_drops_while_polling_are_retried():
    sfn = FakeSfn(drop={"list", "describe"})
    assert run(sfn, [(1, 2)]) == {"bench-1m-2w"}
    assert len(sfn.started) == 1


def test_failed_cell_stops_the_grid():
    sfn = FakeSfn(final="FAILED")
    with pytest.raises(SystemExit, match="bench-1m-2w ended FAILED"):
        run(sfn, [(1, 2), (6, 2)])
    assert len(sfn.started) == 1


def test_real_errors_are_not_retried():
    calls = []

    def expired():
        calls.append(1)
        raise PermissionError("ExpiredTokenException")

    with pytest.raises(PermissionError):
        bench.with_retries(expired, sleep=lambda s: None)
    assert len(calls) == 1


def test_retries_give_up_eventually():
    waits = []

    def down():
        raise ConnectionError("offline")

    with pytest.raises(ConnectionError):
        bench.with_retries(down, attempts=4, sleep=waits.append)
    assert waits == [15, 30, 60]


def test_execution_names_map_back_to_labels():
    assert bench.label_of_execution("bench-18m-4w-20261210-093015") == "bench-18m-4w"
    assert bench.label_of_execution("bench-6m-2w-m52xlarge-20261210-093015") == "bench-6m-2w-m52xlarge"
