"""Watch a replay inbox and save hourly pickup counts by taxi zone."""

import argparse
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from nyc_taxi.streaming import start_replay, verify_snapshot  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, default=ROOT / "data/streaming/demo")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--drain", action="store_true", help="Process available files and exit")
    parser.add_argument("--verify-day", type=date.fromisoformat)
    parser.add_argument("--batch-demand", type=Path, default=ROOT / "data/analytical/zone_hour_demand")
    args = parser.parse_args()
    if args.verify_day and not args.drain:
        parser.error("--verify-day requires --drain")

    run_dir = args.run_dir.resolve()
    spark = (SparkSession.builder.appName("TaxiPickupStreaming").master(args.master)
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    query = None
    try:
        query = start_replay(spark, run_dir, drain=args.drain)
        query.awaitTermination()
        if args.verify_day:
            verify_snapshot(spark, run_dir / "pickup_counts.parquet",
                            args.batch_demand.resolve(), args.verify_day)
    except KeyboardInterrupt:
        pass
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
