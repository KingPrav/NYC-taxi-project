"""Ingestion Lambda: planning logic and the streaming upload, with S3 and HTTP stubbed."""

import datetime as dt
import importlib.util
import io
import sys
import types
from pathlib import Path

import pytest

from crisp import schema
from crisp.config import load_config

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
def lam(monkeypatch):
    spec = importlib.util.spec_from_file_location("ingest", ROOT / "infra/lambda/ingest.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("BUCKET", "crisp-test-bucket")
    return module


def test_file_names_match_the_spark_jobs(lam):
    assert lam.FILE_PREFIX == {s: schema.FILE_PREFIX[s] for s in lam.SERVICES}
    assert lam.TLC_BASE_URL == schema.TLC_BASE_URL


def test_recent_months_look_back_across_new_year(lam):
    assert lam.recent_months(dt.date(2026, 2, 20), 3) == ["2025-11", "2025-12", "2026-01"]


def test_full_plan_fetches_every_file_and_runs_all_jobs_in_order(lam):
    out = lam.plan({"mode": "full", "months": ["2023-01..2023-03"], "placebo": True})
    assert len(out["items"]) == 3 * 2
    names = [s["name"] for s in out["steps"]]
    assert names == [
        "clean (emr)", "train (emr)", "score (emr)", "did (emr)",
        "train (emr_placebo)", "score (emr_placebo)", "did (emr_placebo)",
    ]
    clean = out["steps"][0]["args"]
    assert clean[:4] == ["spark-submit", "--deploy-mode", "client", "--py-files"]
    assert "s3://crisp-test-bucket/code/configs/emr.yaml" in clean
    assert "months=[2023-01,2023-02,2023-03]" in clean
    assert out["run_emr"] is True


def test_step_overrides_are_valid_config_overrides(lam):
    out = lam.plan({"mode": "full", "months": ["2023-01..2023-02"], "jobs": ["clean"]})
    args = out["steps"][0]["args"]
    overrides = [args[i + 1] for i, a in enumerate(args) if a == "--set"]
    cfg = load_config(str(ROOT / "configs/emr.yaml"), overrides)
    assert cfg["months"] == ["2023-01", "2023-02"]
    assert cfg["services"] == ["hvfhv", "yellow"]


def test_auto_plan_fetches_only_new_published_months(lam, monkeypatch):
    in_s3 = {"raw/hvfhv/fhvhv_tripdata_2026-08.parquet", "raw/yellow/yellow_tripdata_2026-08.parquet"}
    published = {"2026-08", "2026-09"}
    monkeypatch.setattr(lam, "s3_size", lambda key: 1 if key in in_s3 else None)
    monkeypatch.setattr(lam, "source_size", lambda url: 1 if url[-15:-8] in published else None)
    out = lam.plan({"mode": "auto", "lookback": 4}, today=dt.date(2026, 12, 8))
    assert out["items"] == [{"service": "hvfhv", "month": "2026-09"}, {"service": "yellow", "month": "2026-09"}]
    assert [s["name"] for s in out["steps"]] == ["clean (emr)", "score (emr)", "did (emr)"]
    assert "model.score_months=[2024-01..2026-09]" in out["steps"][1]["args"]
    overrides = [a for i, a in enumerate(out["steps"][1]["args"]) if out["steps"][1]["args"][i - 1] == "--set"]
    cfg = load_config(str(ROOT / "configs/emr.yaml"), overrides)
    assert cfg["model"]["score_months"][-1] == "2026-09"


def test_auto_plan_with_nothing_new_skips_emr(lam, monkeypatch):
    monkeypatch.setattr(lam, "s3_size", lambda key: 1)
    monkeypatch.setattr(lam, "source_size", lambda url: 1)
    out = lam.plan({"mode": "auto"}, today=dt.date(2026, 12, 8))
    assert (out["items"], out["steps"], out["run_emr"]) == ([], [], False)


def test_unknown_jobs_are_rejected(lam):
    with pytest.raises(ValueError):
        lam.plan({"mode": "full", "months": ["2023-01"], "jobs": ["clean", "deploy"]})


@pytest.fixture()
def fake_transfer(monkeypatch):
    transfer = types.ModuleType("boto3.s3.transfer")
    transfer.TransferConfig = lambda **kw: kw
    for name in ("boto3", "boto3.s3"):
        monkeypatch.setitem(sys.modules, name, sys.modules.get(name) or types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "boto3.s3.transfer", transfer)


class FakeS3:
    def __init__(self):
        self.objects = {}

    def upload_fileobj(self, stream, bucket, key, Config=None):
        self.objects[key] = stream.read()


def test_ingest_streams_the_file_and_checks_its_size(lam, monkeypatch, fake_transfer):
    fake = FakeS3()
    body = b"x" * 1000
    monkeypatch.setattr(lam, "_s3", fake)
    monkeypatch.setattr(lam, "source_size", lambda url: len(body))
    monkeypatch.setattr(lam, "s3_size", lambda key: len(fake.objects[key]) if key in fake.objects else None)
    monkeypatch.setattr(lam.urllib.request, "urlopen", lambda req, timeout: io.BytesIO(body))

    out = lam.handler({"action": "ingest", "service": "yellow", "month": "2025-03"})
    assert out["status"] == "downloaded" and out["bytes"] == 1000
    assert fake.objects["raw/yellow/yellow_tripdata_2025-03.parquet"] == body

    again = lam.handler({"action": "ingest", "service": "yellow", "month": "2025-03"})
    assert again["status"] == "already_in_s3"


def test_ingest_reports_unpublished_months(lam, monkeypatch, fake_transfer):
    monkeypatch.setattr(lam, "source_size", lambda url: None)
    out = lam.handler({"service": "hvfhv", "month": "2030-01"})
    assert out["status"] == "not_published"


def test_emr_entry_point_only_runs_crisp_jobs():
    spec = importlib.util.spec_from_file_location("run_job", ROOT / "emr/run_job.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.ALLOWED == {f"crisp.{j}" for j in ["clean", "train", "score", "did"]}


def test_full_run_can_use_another_uploaded_config(lam):
    out = lam.plan({"mode": "full", "months": ["2024-03", "2025-03"], "jobs": ["train", "score", "did"],
                    "config": "emr_smoke.yaml"})
    assert [s["name"] for s in out["steps"]] == ["train (emr_smoke)", "score (emr_smoke)", "did (emr_smoke)"]
    assert "s3://crisp-test-bucket/code/configs/emr_smoke.yaml" in out["steps"][0]["args"]
    cfg = load_config(str(ROOT / "configs/emr_smoke.yaml"))
    assert cfg["model"]["name"] == "smoke_emr" and cfg["paths"]["clean_table"].startswith("glue.")


@pytest.mark.parametrize("bad", ["../secrets.yaml", "local.yaml", "emr.yaml; rm -rf /"])
def test_only_uploaded_emr_configs_are_accepted(lam, bad):
    with pytest.raises(ValueError):
        lam.plan({"mode": "full", "months": ["2024-03"], "config": bad})
