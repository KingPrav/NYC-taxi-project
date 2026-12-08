import pytest

from crisp.config import expand_months, load_config, next_month
from crisp.zones import crz_zone_ids, zone_lookup


def test_month_range_expands_across_years():
    assert expand_months(["2024-11..2025-02"]) == ["2024-11", "2024-12", "2025-01", "2025-02"]


def test_months_are_deduplicated_and_sorted():
    assert expand_months(["2025-03", "2024-03", "2024-03"]) == ["2024-03", "2025-03"]


@pytest.mark.parametrize("bad", ["2024-13", "2024-3", "24-03", "2025-02..2024-01"])
def test_bad_months_are_rejected(bad):
    with pytest.raises(ValueError):
        expand_months([bad])


def test_next_month_wraps_december():
    assert next_month("2024-12") == "2025-01"


def test_overrides_reach_nested_values(tmp_path):
    path = tmp_path / "c.yaml"
    path.write_text("months: ['2024-03']\ncleaning:\n  max_speed_mph: 80\n")
    cfg = load_config(str(path), ["cleaning.max_speed_mph=70", "months=[2023-01..2023-02]"])
    assert cfg["cleaning"]["max_speed_mph"] == 70
    assert cfg["months"] == ["2023-01", "2023-02"]


def test_crz_has_38_manhattan_zones_below_60th_street():
    ids = crz_zone_ids()
    lookup = zone_lookup()
    assert len(ids) == 38
    assert all(lookup[i][0] == "Manhattan" for i in ids)
    assert {161, 230, 231} <= ids          # Midtown Center, Times Sq, TriBeCa
    assert not {7, 138, 236, 237} & ids    # Astoria, LaGuardia, Upper East Side


def test_extends_deep_merges_the_parent(tmp_path):
    (tmp_path / "base.yaml").write_text("months: ['2024-03']\nmodel:\n  name: a\n  gbt: {maxDepth: 6}\n")
    (tmp_path / "child.yaml").write_text("extends: base.yaml\nmodel:\n  name: b\n")
    cfg = load_config(str(tmp_path / "child.yaml"))
    assert cfg["model"] == {"name": "b", "gbt": {"maxDepth": 6}}
    assert cfg["months"] == ["2024-03"]


def test_placebo_config_moves_the_event_one_year_early():
    cfg = load_config("configs/placebo_local.yaml")
    assert cfg["analysis"]["event_start"].startswith("2024-01-05")
    assert cfg["model"]["train_months"] == ["2022-03"]
    assert cfg["model"]["gbt"]["maxBins"] == 300   # inherited from local.yaml


def test_before_period_is_never_a_training_month():
    # A training month can only be scored on its few held-out days, which makes
    # the DiD baseline too thin (Phase 3 placebo). Keep the before period unseen.
    for path in ("configs/local.yaml", "configs/placebo_local.yaml", "configs/emr.yaml", "configs/emr_placebo.yaml"):
        model = load_config(path)["model"]
        assert not set(model["train_months"]) & set(model["score_months"]), path


def test_emr_configs_read_the_iceberg_table_and_split_the_years():
    main = load_config("configs/emr.yaml")
    placebo = load_config("configs/emr_placebo.yaml")
    assert main["paths"]["clean_table"].startswith("glue.")
    assert main["months"][0] == "2023-01" and main["months"][-1] == "2025-12"
    assert placebo["paths"] == main["paths"]          # inherited
    assert len(main["model"]["train_months"]) == 12      # ranges are expanded
    assert placebo["model"]["score_months"][-1] == "2024-12"
    assert placebo["analysis"]["event_start"].startswith("2024-01-05")
