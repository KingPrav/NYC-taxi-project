"""Train the pre-toll trip-duration models and compare them on held-out days.

    python -m crisp.train --config configs/local.yaml
    python -m crisp.train --config configs/local.yaml --set model.tune=true

Three models, all predicting log(duration) and all scored on the same held-out days:
  median   median duration of the zone pair x hour in training (the naive baseline)
  linear   linear regression with pickup-zone, drop-off-zone, hour, day-of-week and
           company fixed effects plus log distance (the econometric baseline)
  gbt      gradient-boosted trees on zones (categorical), hour, day of week, company,
           log distance and the zone-pair medians

Only pre-toll trips are used. The GBT model, zone-pair statistics and a metadata file
go to models/<name>/; metrics go to results/model/<name>_metrics.json.
"""

from __future__ import annotations

import sys
import time
from typing import Dict

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler, VectorIndexer
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from crisp import conformal
from crisp.config import base_parser, load_config
from crisp.features import (
    CATEGORICAL,
    CONTINUOUS,
    LABEL,
    PairStats,
    add_basic_features,
    load_clean,
    split_by_day,
)
from crisp.spark import get_spark
from crisp.storage import models_path, results_path, write_json

PRED = "pred_log"
# VectorIndexer treats a feature as categorical when it has at most this many values.
# Zones (263) qualify; continuous features never pass through the indexer.
MAX_CATEGORIES = 280


def company_indexer() -> StringIndexer:
    return StringIndexer(inputCol="company", outputCol="company_idx", handleInvalid="keep")


def gbt_pipeline(params: dict, seed: int) -> Pipeline:
    cat_raw = VectorAssembler(inputCols=CATEGORICAL, outputCol="cat_raw")
    # Marks every categorical column as categorical in the vector metadata, so the
    # trees split zones into groups instead of treating zone IDs as numbers.
    cat_vec = VectorIndexer(
        inputCol="cat_raw", outputCol="cat_vec", maxCategories=MAX_CATEGORIES, handleInvalid="keep"
    )
    features = VectorAssembler(inputCols=["cat_vec"] + CONTINUOUS, outputCol="features")
    gbt = GBTRegressor(labelCol=LABEL, featuresCol="features", predictionCol=PRED, seed=seed, **params)
    return Pipeline(stages=[company_indexer(), cat_raw, cat_vec, features, gbt])


def linear_pipeline(params: dict) -> Pipeline:
    onehot = OneHotEncoder(
        inputCols=CATEGORICAL, outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep"
    )
    features = VectorAssembler(inputCols=[f"{c}_ohe" for c in CATEGORICAL] + ["log_miles"], outputCol="lin_features")
    lr = LinearRegression(
        labelCol=LABEL, featuresCol="lin_features", predictionCol=PRED, elasticNetParam=0.0, **params
    )
    return Pipeline(stages=[company_indexer(), onehot, features, lr])


def smearing_factor(pred: DataFrame) -> float:
    """Duan's smearing: exp(predicted log) estimates the median trip time, so multiply
    by mean(exp(residual)) from training to get the mean in minutes."""
    return float(pred.agg(F.avg(F.exp(F.col(LABEL) - F.col(PRED)))).collect()[0][0])


def evaluate(pred: DataFrame, smear: float) -> Dict[str, float]:
    """RMSE / MAE / R² on the log scale and in minutes, plus MAPE, in one pass."""
    y, p = F.col(LABEL), F.col(PRED)
    actual = F.col("duration_min")
    pred_min = F.exp(p) * F.lit(smear)
    row = pred.agg(
        F.count(F.lit(1)).alias("n"),
        F.sum(y).alias("sy"),
        F.sum(y * y).alias("syy"),
        F.sum((y - p) ** 2).alias("sse_log"),
        F.sum(F.abs(y - p)).alias("sae_log"),
        F.sum(actual).alias("sa"),
        F.sum(actual * actual).alias("saa"),
        F.sum((actual - pred_min) ** 2).alias("sse_min"),
        F.sum(F.abs(actual - pred_min)).alias("sae_min"),
        F.sum(F.abs(actual - pred_min) / actual).alias("sape"),
    ).collect()[0]
    n = row["n"]
    sst_log = row["syy"] - row["sy"] ** 2 / n
    sst_min = row["saa"] - row["sa"] ** 2 / n
    return {
        "n": n,
        "rmse_log": (row["sse_log"] / n) ** 0.5,
        "mae_log": row["sae_log"] / n,
        "r2_log": 1 - row["sse_log"] / sst_log,
        "rmse_min": (row["sse_min"] / n) ** 0.5,
        "mae_min": row["sae_min"] / n,
        "r2_min": 1 - row["sse_min"] / sst_min,
        "mape_pct": 100 * row["sape"] / n,
    }


def tune_gbt(train: DataFrame, cfg: dict, seed: int) -> dict:
    """Pick maxDepth / maxIter on a small sample (tuning on everything is too costly)."""
    model_cfg = cfg["model"]
    fraction = min(1.0, model_cfg.get("tune_fraction", 0.01) / model_cfg.get("train_fraction", 1.0))
    sample = train.sample(False, fraction, seed)
    pipeline = gbt_pipeline(dict(model_cfg["gbt"]), seed)
    gbt = pipeline.getStages()[-1]
    grid_cfg = model_cfg.get("tune_grid") or {}
    grid = ParamGridBuilder()
    for name, values in grid_cfg.items():
        grid = grid.addGrid(gbt.getParam(name), values)
    tvs = TrainValidationSplit(
        estimator=pipeline,
        estimatorParamMaps=grid.build(),
        evaluator=RegressionEvaluator(labelCol=LABEL, predictionCol=PRED, metricName="rmse"),
        trainRatio=0.8,
        seed=seed,
    )
    fitted = tvs.fit(sample)
    scores = list(fitted.validationMetrics)
    best = fitted.getEstimatorParamMaps()[scores.index(min(scores))]
    chosen = {param.name: value for param, value in best.items()}
    print(f"[tune] best {chosen} (validation RMSE on log scale {min(scores):.4f})")
    return chosen


def run(spark, cfg: dict) -> dict:
    """Train and evaluate the three models; returns the metrics summary."""
    model_cfg = cfg["model"]
    seed = int(cfg.get("seed", 42))
    start = time.time()
    trips = load_clean(spark, cfg, model_cfg["train_months"]).where(~F.col("post_toll"))
    fraction = float(model_cfg.get("train_fraction", 1.0))
    if fraction < 1.0:
        trips = trips.sample(False, fraction, seed)
    trips = split_by_day(
        add_basic_features(trips), model_cfg["test_fraction"], seed, model_cfg.get("calib_fraction", 0.15)
    )

    train_raw = trips.where(~F.col("is_test") & ~F.col("is_calib"))
    calib_raw = trips.where(F.col("is_calib"))
    test_raw = trips.where(F.col("is_test"))
    test_days = sorted(str(r[0]) for r in test_raw.select("pickup_date").distinct().collect())
    if not test_days:
        raise SystemExit("No held-out days: add training months or raise model.test_fraction.")

    stats = PairStats.fit(train_raw, int(model_cfg.get("min_group_trips", 5)))
    train = stats.apply(train_raw).cache()
    test = stats.apply(test_raw).cache()
    n_train = train.count()
    print(f"[data] {n_train:,} training trips, {test.count():,} test trips on {len(test_days)} held-out days")

    metrics, smear = {}, {}

    # 1. Median baseline: nothing to fit beyond the zone-pair x hour medians.
    base_train = train.withColumn(PRED, F.col("baseline_log"))
    smear["median"] = smearing_factor(base_train)
    metrics["median"] = evaluate(test.withColumn(PRED, F.col("baseline_log")), smear["median"])
    print(f"[median] test {fmt(metrics['median'])}")

    # 2. Linear fixed effects.
    t0 = time.time()
    linear = linear_pipeline(dict(model_cfg.get("linear") or {})).fit(train)
    smear["linear"] = smearing_factor(linear.transform(train))
    metrics["linear"] = evaluate(linear.transform(test), smear["linear"])
    metrics["linear"]["fit_seconds"] = round(time.time() - t0, 1)
    print(f"[linear] test {fmt(metrics['linear'])}")

    # 3. Gradient-boosted trees.
    gbt_params = dict(model_cfg["gbt"])
    if model_cfg.get("tune"):
        gbt_params.update(tune_gbt(train, cfg, seed))
    t0 = time.time()
    gbt = gbt_pipeline(gbt_params, seed).fit(train)
    smear["gbt"] = smearing_factor(gbt.transform(train))
    metrics["gbt"] = evaluate(gbt.transform(test), smear["gbt"])
    metrics["gbt"]["fit_seconds"] = round(time.time() - t0, 1)
    metrics["gbt"]["train_r2_log"] = evaluate(gbt.transform(train), smear["gbt"])["r2_log"]
    print(f"[gbt] test {fmt(metrics['gbt'])}")

    # 4. Prediction intervals, sized on calibration days, checked on test days.
    alpha = float(model_cfg.get("interval_alpha", 0.2))
    conf = conformal.fit(gbt.transform(stats.apply(calib_raw)), alpha)
    with_interval = conformal.apply(gbt.transform(test), conf)
    interval = {"target_coverage": 1 - alpha, "overall": conformal.coverage(with_interval)}
    for service in sorted(r[0] for r in test.select("service").distinct().collect()):
        interval[service] = conformal.coverage(with_interval.where(F.col("service") == service))
    print(
        f"[interval] {100 * (1 - alpha):.0f}% intervals cover {100 * interval['overall']['inside']:.1f}% "
        f"of test trips ({conf['n_calib']:,} calibration trips)"
    )

    importances = gbt.stages[-1].featureImportances.toArray().tolist()
    feature_names = CATEGORICAL + CONTINUOUS
    name = model_cfg["name"]
    summary = {
        "model": name,
        "train_months": model_cfg["train_months"],
        "train_fraction": fraction,
        "train_trips": n_train,
        "test_days": test_days,
        "gbt_params": gbt_params,
        "metrics": metrics,
        "prediction_interval": interval,
        "gbt_rmse_min_vs_median_pct": round(100 * (1 - metrics["gbt"]["rmse_min"] / metrics["median"]["rmse_min"]), 2),
        "gbt_feature_importance": dict(sorted(zip(feature_names, importances), key=lambda kv: -kv[1])),
        "seconds": round(time.time() - start, 1),
    }

    out = models_path(cfg, name)
    gbt.write().overwrite().save(f"{out}/gbt")
    linear.write().overwrite().save(f"{out}/linear")
    stats.save(f"{out}/pair_stats")
    write_json(
        spark,
        f"{out}/meta.json",
        {
            "global_med_log": stats.global_med_log,
            "min_trips": stats.min_trips,
            "smear": smear,
            "train_months": model_cfg["train_months"],
            "test_fraction": model_cfg["test_fraction"],
            "seed": seed,
            "calib_fraction": model_cfg.get("calib_fraction", 0.15),
            "test_days": test_days,
            "conformal": conf,
        },
    )
    write_json(spark, results_path(cfg, "model", f"{name}_metrics.json"), summary)
    print(
        f"[done] GBT RMSE {summary['gbt_rmse_min_vs_median_pct']}% below the median baseline; "
        f"model saved to {out} ({summary['seconds']}s)"
    )
    train.unpersist()
    test.unpersist()
    return summary


def main(argv=None) -> int:
    parser = base_parser("Train pre-toll trip-duration models.")
    args = parser.parse_args(argv)
    cfg = load_config(args.config, args.set)
    spark = get_spark(cfg, "crisp-train")
    try:
        run(spark, cfg)
    finally:
        spark.stop()
    return 0


def fmt(m: dict) -> str:
    return (
        f"R²(log)={m['r2_log']:.3f}  RMSE={m['rmse_min']:.2f} min  "
        f"MAE={m['mae_min']:.2f} min  MAPE={m['mape_pct']:.1f}%"
    )


if __name__ == "__main__":
    sys.exit(main())
