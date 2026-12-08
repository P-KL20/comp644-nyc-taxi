"""Run Phase 5 chronological validation/refit/test for hourly taxi demand."""
import argparse
import csv
import math
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from nyc_taxi.demand_model import (  # noqa: E402
    verify_input_columns, period_split, build_training_profile,
    make_model_frame, training_baseline, baseline_predict,
    models, rf_training_sample, regression_metrics,
)

EXPECTED = {"train": 3478920, "validation": 1170240,
            "refit": 4649160, "test": 2321400}


def evaluate(phase, name, df, records, rf_percent):
    score = regression_metrics(df)
    if not (math.isfinite(score["mae"]) and math.isfinite(score["rmse"])):
        raise AssertionError(f"Non-finite metric for {name} during {phase}")
    if score["mae"] < 0 or score["rmse"] + 1e-7 < score["mae"]:
        raise AssertionError(f"Unexpected regression metric relationship: {score}")
    row = {"period": phase, "model": name, **score,
           "rf_train_percent": rf_percent if name == "random_forest" else 100}
    print(row, flush=True)
    records.append(row)


def run_stage(phase, fit_df, eval_df, records, rf_percent, *, save=False):
    profile, global_mean = build_training_profile(fit_df)
    base = training_baseline(fit_df)
    evaluate(phase, "historical_baseline",
             baseline_predict(eval_df, base, global_mean), records, rf_percent)

    # The source dataset is cheap to scan (~31 MB Parquet); do not materialize
    # many 3M+ row cached copies or collect the training set into Python.
    train_frame = make_model_frame(fit_df, profile, global_mean,
                                   for_training=True)
    eval_frame = make_model_frame(eval_df, profile, global_mean)
    fitted = {}
    for name, estimator in models().items():
        source = rf_training_sample(train_frame, rf_percent) \
            if name == "random_forest" else train_frame
        if name == "random_forest":
            count = source.count()
            print(f"RF deterministic training subset: {count} zone-hours")
            if count == 0:
                raise RuntimeError("RF sample was empty")
        fitted[name] = estimator.fit(source)
        evaluate(phase, name, fitted[name].transform(eval_frame),
                 records, rf_percent)
    if save:
        output = ROOT / "outputs/models"
        output.mkdir(parents=True, exist_ok=True)
        for name, fitted_model in fitted.items():
            fitted_model.write().overwrite().save(
                str(output / f"phase5_{name}_refit"))
        print(f"Saved refit models under {output}")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--rf-percent", type=int, default=5,
                    help="Deterministic percentage of TRAIN hours for RF (1..100)")
    ap.add_argument("--skip-row-count-check", action="store_true",
                    help="For debugging synthetic/partial data only; not for final run")
    args = ap.parse_args()
    if not 1 <= args.rf_percent <= 100:
        ap.error("--rf-percent must be in 1..100")
    spark = (SparkSession.builder.appName("COMP644-Phase5-Demand-Models")
             .master(args.master).config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = ROOT / "data/analytical/zone_hour_demand"
        if not source.is_dir():
            raise FileNotFoundError(f"Missing Phase 3 artifact: {source}")
        raw = spark.read.parquet(str(source))
        verify_input_columns(raw)
        audit = raw.agg(
            F.count("*").alias("rows"),
            F.sum("pickup_count").alias("pickups"),
            F.sum(F.when(F.col("pickup_count") == 0, 1).otherwise(0))
             .alias("zero_rows"),
            F.sum(F.when(F.col("pickup_count").isNull() |
                (F.col("pickup_count") < 0) |
                F.col("pickup_hour").isNull() |
                F.col("PULocationID").isNull(), 1).otherwise(0))
             .alias("invalid_rows"),
        ).first()
        print(f"Full input audit: {audit.asDict()}")
        if audit["invalid_rows"] != 0:
            raise AssertionError("Invalid keys or pickup counts in modeling input")
        if not args.skip_row_count_check and (
            audit["rows"], audit["pickups"], audit["zero_rows"]
        ) != (6970560, 128202394, 3591988):
            raise AssertionError("Modeling input does not match validated analytical counts")
        partitions = period_split(raw)
        for name, df in partitions.items():
            n = df.count()
            print(f"{name}: {n} rows", flush=True)
            if not args.skip_row_count_check and n != EXPECTED[name]:
                raise AssertionError(f"{name}: expected {EXPECTED[name]}, got {n}")
        print("Forecast protocol: rolling ONE-HOUR-AHEAD using observed past hours.")
        print("Leakage guard: do not use trailing_24h_mean, the current-inclusive mean.")
        records = []
        run_stage("validation_2024H2", partitions["train"],
                  partitions["validation"], records, args.rf_percent)
        validation = [r for r in records if r["period"] == "validation_2024H2"]
        selected = min(validation, key=lambda x: x["mae"])
        print(f"Validation leader by MAE: {selected['model']} "
              f"MAE={selected['mae']:.6f} (do not select by 2025 test).")
        run_stage("test_2025", partitions["refit"],
                  partitions["test"], records, args.rf_percent, save=True)
        output = ROOT / "docs/phase5_demand_metrics.csv"
        output.parent.mkdir(parents=True, exist_ok=True)
        fields = ["period", "model", "rows", "mae", "rmse",
                  "zero_rows", "rf_train_percent"]
        with output.open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            w.writerows(records)
        print(f"Metrics: {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
