"""Structured Streaming aggregation for the local taxi replay."""

from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

REPLAY_SCHEMA = "tpep_pickup_datetime TIMESTAMP_NTZ, PULocationID BIGINT"
OUTPUT_COLUMNS = ("window_start", "window_end", "PULocationID", "pickup_count")


def pickup_counts(spark, inbox):
    trips = (
        spark.readStream.schema(REPLAY_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .parquet(str(inbox))
    )
    return (
        trips.groupBy(
            F.window("tpep_pickup_datetime", "1 hour"), "PULocationID"
        )
        .agg(F.count("*").alias("pickup_count"))
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "PULocationID",
            "pickup_count",
        )
    )


def start_replay(spark, run_dir, *, drain=False):
    inbox = run_dir / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    output = run_dir / "pickup_counts.parquet"

    def save_snapshot(batch, batch_id):
        # Complete mode gives the full aggregate on every batch. Replacing one
        # file also makes retried batches safe if Spark has yet to commit them.
        with TemporaryDirectory(prefix="snapshot-", dir=run_dir) as temp:
            staging = Path(temp) / "parquet"
            batch.coalesce(1).write.parquet(str(staging))
            part = next(staging.glob("part-*.parquet"))
            part.replace(output)
        print(f"Batch {batch_id}: saved {output.name}", flush=True)

    writer = (
        pickup_counts(spark, inbox).writeStream.outputMode("complete")
        .option("checkpointLocation", str(run_dir / "checkpoint"))
        .foreachBatch(save_snapshot)
    )
    if drain:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="2 seconds").start()


def verify_snapshot(spark, output, batch_demand, day):
    actual = spark.read.parquet(str(output)).select(*OUTPUT_COLUMNS)
    expected = (
        spark.read.parquet(str(batch_demand))
        .where((F.to_date("pickup_hour") == F.lit(day)) & (F.col("pickup_count") > 0))
        .select(
            F.col("pickup_hour").alias("window_start"),
            F.expr("pickup_hour + INTERVAL 1 HOUR").alias("window_end"),
            "PULocationID",
            "pickup_count",
        )
    )
    if actual.exceptAll(expected).limit(1).count() or expected.exceptAll(actual).limit(1).count():
        raise AssertionError(f"Streaming snapshot differs from batch demand for {day}")

    totals = actual.agg(
        F.count("*").alias("zone_hours"), F.sum("pickup_count").alias("pickups")
    ).first()
    if totals.pickups is None:
        raise AssertionError(f"No pickup counts for {day}")
    print(f"Verified {totals.pickups:,} pickups across {totals.zone_hours:,} zone-hours")
