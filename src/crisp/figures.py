"""Report figures from the files in results/ (laptop only, no Spark).

    pip install -e ".[figures]"
    python -m crisp.figures                  # writes results/figures/*.png
    python -m crisp.figures --model gbt_emr --placebo placebo_emr

Figures:
  did_same_month.png   headline: each 2025 month vs the same month of 2024, 95% CIs,
                       with the placebo (2024 vs 2023) alongside
  season_confound.png  why: DiD against pooled 2024 swings with the season, and the
                       placebo, with no toll, swings the same way
  daily_gap.png        treated minus control gap per day (7-day mean), 2024-2025
  model.png            test-set error of the three models and GBT feature importance
  scaling.png          Phase 5: cluster time vs data size and speedup per job
  zone_map.png         change in gap by pickup zone, 2025 vs 2024, toll zone outlined
                       (needs the TLC taxi zone shapefile in data/reference/taxi_zones/)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from crisp.zones import crz_zone_ids  # noqa: E402

EVENT = pd.Timestamp("2025-01-05")
COLORS = {"hvfhv": "#2a6fdb", "yellow": "#e0a100", "all": "#444444", "placebo": "#999999"}
LABELS = {"hvfhv": "Uber/Lyft", "yellow": "Yellow taxi", "all": "All trips"}


def _did(results: Path, name: str) -> pd.DataFrame:
    df = pd.read_csv(results / "did" / f"{name}_did.csv")
    if "basis" not in df:
        df["basis"] = "pooled_pre"
    return df


def _months(df: pd.DataFrame) -> pd.DataFrame:
    out = df[df["post"].str.match(r"^\d{4}-\d{2}$")].copy()
    out["month"] = out["post"].str[5:].astype(int)
    return out


def _save(fig, out: Path, name: str) -> None:
    fig.tight_layout()
    fig.savefig(out / name, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {out / name}")


def did_same_month(results: Path, model: str, placebo: str, out: Path) -> None:
    real, plac = _did(results, model), _did(results, placebo)
    if not (real["basis"] == "same_month").any():
        print("skip did_same_month: no same_month rows yet (rerun crisp.did)")
        return
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    for ax, service in zip(axes, ("hvfhv", "yellow")):
        for df, color, label, shift in ((real, COLORS[service], "2025 vs 2024 (toll)", -0.12),
                                        (plac, COLORS["placebo"], "2024 vs 2023 (placebo)", 0.12)):
            m = _months(df[(df["basis"] == "same_month") & (df["service"] == service)])
            if m.empty:
                continue
            ax.errorbar(m["month"] + shift, m["did_pct"],
                        yerr=[m["did_pct"] - m["ci_low_pct"], m["ci_high_pct"] - m["did_pct"]],
                        fmt="o", color=color, capsize=3, label=label)
            pooled = df[(df["basis"] == "same_month") & (df["service"] == service) & (df["post"] == "all_matched")]
            if not pooled.empty:
                r = pooled.iloc[0]
                ax.axhline(r["did_pct"], color=color, lw=1, ls="--")
        ax.axhline(0, color="black", lw=0.8)
        ax.set_title(LABELS[service])
        ax.set_xticks(range(1, 13))
        ax.set_xticklabels(list("JFMAMJJASOND"))
        ax.set_xlabel("month")
        ax.grid(alpha=0.3)
    axes[0].set_ylabel("DiD in travel-time gap (%)\n<0 = toll-zone trips got faster")
    axes[0].legend(loc="lower right", fontsize=8)
    fig.suptitle("Same-month difference-in-differences, 95% day-clustered bootstrap CIs (dashed = mean of months)")
    _save(fig, out, "did_same_month.png")


def season_confound(results: Path, model: str, placebo: str, out: Path) -> None:
    real, plac = _did(results, model), _did(results, placebo)
    fig, ax = plt.subplots(figsize=(8, 4))
    for df, color, label in ((real, COLORS["all"], "2025 vs pooled 2024 (toll)"),
                             (plac, COLORS["placebo"], "2024 vs pooled H2 2023 (placebo, no toll)")):
        m = _months(df[(df["basis"] == "pooled_pre") & (df["service"] == "all")])
        ax.plot(m["month"], m["did_pct"], "o-", color=color, label=label)
        ax.fill_between(m["month"], m["ci_low_pct"], m["ci_high_pct"], color=color, alpha=0.15)
    ax.axhline(0, color="black", lw=0.8)
    ax.set_xticks(range(1, 13))
    ax.set_xticklabels(list("JFMAMJJASOND"))
    ax.set_ylabel("DiD vs pooled 'before' (%)")
    ax.set_title("Against a pooled 'before', monthly DiD follows the season, toll or not")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    _save(fig, out, "season_confound.png")


def daily_gap(results: Path, model: str, out: Path) -> None:
    path = results / "did" / f"{model}_days.csv"
    if not path.exists():
        print(f"skip daily_gap: {path} not found")
        return
    days = pd.read_csv(path, parse_dates=["pickup_date"])
    fig, ax = plt.subplots(figsize=(11, 4))
    for service in ("hvfhv", "yellow"):
        d = days[days["service"] == service].pivot_table(
            index="pickup_date", columns="crz_trip", values=["trips", "sum_gap_log"], aggfunc="sum")
        gap = d[("sum_gap_log", True)] / d[("trips", True)] - d[("sum_gap_log", False)] / d[("trips", False)]
        gap = 100 * np.expm1(gap.sort_index().rolling(7, min_periods=4).mean())
        ax.plot(gap.index, gap, color=COLORS[service], lw=1.2, label=LABELS[service])
    ax.axvline(EVENT, color="red", lw=1, ls="--", label="toll starts (5 Jan 2025)")
    ax.axhline(0, color="black", lw=0.8)
    ax.set_ylabel("toll-zone minus other trips (%)\n7-day mean of log gap")
    ax.set_title("Gap between actual and predicted travel time: toll-zone trips relative to others")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    _save(fig, out, "daily_gap.png")


def model_figure(results: Path, model: str, out: Path) -> None:
    m = json.loads((results / "model" / f"{model}_metrics.json").read_text())
    fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4))
    names = [k for k in ("median", "linear", "gbt") if k in m["metrics"]]
    rmse = [m["metrics"][k]["rmse_min"] for k in names]
    mape = [m["metrics"][k]["mape_pct"] for k in names]
    x = np.arange(len(names))
    a.bar(x - 0.2, rmse, 0.4, label="RMSE (min)", color="#2a6fdb")
    a.bar(x + 0.2, mape, 0.4, label="MAPE (%)", color="#e0a100")
    a.set_xticks(x)
    a.set_xticklabels(["route median", "linear", "GBT"][: len(names)] if names == ["median", "linear", "gbt"] else names)
    a.set_title("Held-out test days (2023), lower is better")
    a.legend(fontsize=8)
    a.grid(alpha=0.3, axis="y")
    imp = pd.Series(m["gbt_feature_importance"]).sort_values()
    b.barh(imp.index, imp.values, color="#444444")
    b.set_title(f"GBT feature importance (R² log {m['metrics']['gbt']['r2_log']:.3f})")
    _save(fig, out, "model.png")


def scaling(results: Path, out: Path) -> None:
    path = results / "scaling" / "bench_runs.csv"
    if not path.exists():
        print(f"skip scaling: {path} not found")
        return
    df = pd.read_csv(path)
    fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4))
    for cores, color in ((2, "#2a6fdb"), (4, "#e0a100")):
        d = df[df["cores"] == cores].sort_values("months")
        a.plot(d["months"], d["cluster_min"], "o-", color=color, label=f"{cores} workers")
        for _, r in d.iterrows():
            a.annotate(f"${r['cost_usd']:.2f}", (r["months"], r["cluster_min"]), textcoords="offset points",
                       xytext=(6, -4 if cores == 4 else 4), fontsize=8, color=color)
    a.set_xlim(0, df["months"].max() + 2.5)
    a.set_xlabel("months of data")
    a.set_ylabel("cluster minutes (incl. startup)")
    a.set_title("Time and cost vs data size")
    a.legend(fontsize=8)
    a.grid(alpha=0.3)
    jobs = ["clean_min", "train_min", "score_min", "jobs_min"]
    two = df[df["cores"] == 2].set_index("months")
    four = df[df["cores"] == 4].set_index("months")
    months = sorted(set(two.index) & set(four.index))
    w = 0.8 / len(months)
    for i, n in enumerate(months):
        sp = [two.loc[n, j] / four.loc[n, j] for j in jobs]
        b.bar(np.arange(len(jobs)) + (i - (len(months) - 1) / 2) * w, sp, w, label=f"{n} month" + ("s" if n > 1 else ""))
    b.axhline(2, color="black", ls="--", lw=0.8, label="ideal (2×)")
    b.axhline(1, color="black", lw=0.8)
    b.set_xticks(range(len(jobs)))
    b.set_xticklabels(["clean", "train", "score", "all jobs"])
    b.set_ylabel("speedup, 2 → 4 workers")
    b.set_title("Speedup grows with data size")
    b.legend(fontsize=8)
    b.grid(alpha=0.3, axis="y")
    _save(fig, out, "scaling.png")


def zone_map(results: Path, model: str, shapes: Path, out: Path, service: str = "hvfhv", min_trips: int = 20000) -> None:
    shp = shapes / "taxi_zones.shp"
    zh_path = results / "gaps" / f"{model}_zone_hour.csv"
    if not shp.exists() or not zh_path.exists():
        print(f"skip zone_map: need {shp} and {zh_path}")
        return
    import shapefile  # pyshp
    from matplotlib.collections import PatchCollection
    from matplotlib.patches import Polygon

    zh = pd.read_csv(zh_path, usecols=["service", "year", "pu_zone", "trips", "mean_gap_log"])
    zh = zh[zh["service"] == service]
    zh["s"] = zh["trips"] * zh["mean_gap_log"]
    g = zh.groupby(["pu_zone", "year"])[["trips", "s"]].sum().unstack("year")
    g = g[(g[("trips", 2024)] >= min_trips) & (g[("trips", 2025)] >= min_trips)]
    change = g[("s", 2025)] / g[("trips", 2025)] - g[("s", 2024)] / g[("trips", 2024)]
    # Relative to zones outside the toll zone, as in the DiD.
    outside = change[~change.index.isin(crz_zone_ids())]
    weights = g.loc[outside.index, ("trips", 2025)]
    rel = 100 * np.expm1(change - np.average(outside, weights=weights))

    reader = shapefile.Reader(str(shp))
    fields = [f[0] for f in reader.fields[1:]]
    id_field = "LocationID" if "LocationID" in fields else "OBJECTID"
    patches, values, crz_patches = [], [], []
    for sr in reader.iterShapeRecords():
        zid = int(sr.record[fields.index(id_field)])
        pts, parts = sr.shape.points, list(sr.shape.parts) + [len(sr.shape.points)]
        for i in range(len(parts) - 1):
            poly = Polygon(pts[parts[i]:parts[i + 1]], closed=True)
            patches.append(poly)
            values.append(rel.get(zid, np.nan))
            if zid in crz_zone_ids():
                crz_patches.append(Polygon(pts[parts[i]:parts[i + 1]], closed=True))
    values = np.array(values, dtype=float)
    lim = np.nanpercentile(np.abs(values), 95)

    fig, ax = plt.subplots(figsize=(8, 7.5))
    # Negative change = faster than predicted = blue.
    cmap = matplotlib.colormaps["RdBu_r"].copy()
    cmap.set_bad("#eeeeee")
    pc = PatchCollection(patches, cmap=cmap, edgecolor="white", linewidth=0.2)
    pc.set_array(np.ma.masked_invalid(values))
    pc.set_clim(-lim, lim)
    ax.add_collection(pc)
    ax.add_collection(PatchCollection(crz_patches, facecolor="none", edgecolor="black", linewidth=0.6))
    ax.autoscale_view()
    ax.set_aspect("equal")
    ax.axis("off")
    cb = fig.colorbar(pc, ax=ax, shrink=0.6)
    cb.set_label("change in gap 2025 vs 2024, relative to non-toll zones (%)\nblue = faster than predicted")
    ax.set_title(f"{LABELS[service]} trips by pickup zone\n(toll zone outlined; grey = under {min_trips:,} trips a year)", fontsize=11)
    _save(fig, out, f"zone_map_{service}.png")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Report figures from results/.")
    p.add_argument("--results", default="results")
    p.add_argument("--model", default="gbt_emr")
    p.add_argument("--placebo", default="placebo_emr")
    p.add_argument("--shapes", default="data/reference/taxi_zones")
    args = p.parse_args(argv)
    results = Path(args.results)
    out = results / "figures"
    out.mkdir(parents=True, exist_ok=True)
    did_same_month(results, args.model, args.placebo, out)
    season_confound(results, args.model, args.placebo, out)
    daily_gap(results, args.model, out)
    model_figure(results, args.model, out)
    scaling(results, out)
    for service in ("hvfhv", "yellow"):
        zone_map(results, args.model, Path(args.shapes), out, service)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
