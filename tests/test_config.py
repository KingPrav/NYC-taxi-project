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
    assert cfg["model"]["train_months"] == ["2023-03"]
    assert cfg["model"]["gbt"]["maxBins"] == 300   # inherited from local.yaml
