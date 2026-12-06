"""Run settings: a YAML file plus command-line overrides."""

from __future__ import annotations

import argparse
import re
from typing import Any, Iterable, List

import yaml

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def base_parser(description: str) -> argparse.ArgumentParser:
    """Argument parser shared by every job: --config and repeatable --set key=value."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config", required=True, help="path to a YAML config, e.g. configs/local.yaml")
    parser.add_argument(
        "--set",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="override a config value; dotted keys reach nested values, e.g. --set cleaning.max_speed_mph=70",
    )
    return parser


def load_config(path: str, overrides: Iterable[str] = ()) -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f) or {}
    for item in overrides:
        key, sep, raw = item.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"override must look like key=value, got {item!r}")
        _set_dotted(cfg, key.strip(), yaml.safe_load(raw))
    cfg["months"] = expand_months(cfg.get("months", []))
    return cfg


def expand_months(items: Any) -> List[str]:
    """Turn ["2024-03", "2023-01..2023-03"] into a sorted list of unique YYYY-MM strings."""
    if isinstance(items, str):
        items = [items]
    months = set()
    for item in items or []:
        item = str(item).strip()
        if ".." in item:
            start, end = (part.strip() for part in item.split("..", 1))
            _check_month(start)
            _check_month(end)
            if start > end:
                raise ValueError(f"month range runs backwards: {item}")
            current = start
            while current <= end:
                months.add(current)
                current = next_month(current)
        else:
            _check_month(item)
            months.add(item)
    return sorted(months)


def next_month(month: str) -> str:
    year, mon = int(month[:4]), int(month[5:7])
    return f"{year + 1}-01" if mon == 12 else f"{year}-{mon + 1:02d}"


def _check_month(month: str) -> None:
    if not _MONTH.match(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")


def _set_dotted(cfg: dict, key: str, value: Any) -> None:
    node = cfg
    parts = key.split(".")
    for part in parts[:-1]:
        node = node.setdefault(part, {})
        if not isinstance(node, dict):
            raise ValueError(f"cannot set {key}: {part} is not a section")
    node[parts[-1]] = value
