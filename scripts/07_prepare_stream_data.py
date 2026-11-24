"""Prepare one Parquet replay file per hour of a historical pickup day."""

import argparse
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]


def prepare(spark, source, destination, day):
    if destination.exists():
        raise FileExistsError(f"Use a new prepared directory: {destination}")

    trips = spark.read.parquet(str(source))
    pickup = F.col("tpep_pickup_datetime")
    start = F.lit(day.isoformat()).cast("timestamp_ntz")
    end = F.lit((day + timedelta(days=1)).isoformat()).cast("timestamp_ntz")
    replay = (
        trips.where(F.col("is_demand_eligible") & (pickup >= start) & (pickup < end))
        .select(pickup, F.col("PULocationID"))
        .withColumn("replay_hour", F.hour(pickup))
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="prepare-", dir=destination.parent) as temp:
        temp = Path(temp)
        partitioned = temp / "partitioned"
        replay.repartition("replay_hour").write.partitionBy("replay_hour").parquet(
            str(partitioned)
        )
        staged = temp / "ready"
        staged.mkdir()
        for partition in sorted(partitioned.glob("replay_hour=*")):
            hour = int(partition.name.split("=")[1])
            files = list(partition.glob("part-*.parquet"))
            if len(files) != 1:
                raise RuntimeError(f"Expected one Parquet file for hour {hour}")
            files[0].rename(staged / f"{day:%Y-%m-%d}-{hour:02d}.parquet")
        count = len(list(staged.glob("*.parquet")))
        if count == 0:
            raise ValueError(f"No demand-eligible trips on {day}")
        staged.rename(destination)
    print(f"Prepared {count} hourly files in {destination}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", type=date.fromisoformat, default=date(2024, 1, 15))
    parser.add_argument("--source", type=Path, default=ROOT / "data/analytical/trip_features")
    parser.add_argument("--prepared", type=Path, default=ROOT / "data/streaming/prepared")
    parser.add_argument("--master", default="local[2]")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("TaxiReplayPrepare").master(args.master)
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    try:
        prepare(spark, args.source.resolve(), args.prepared.resolve(), args.day)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
