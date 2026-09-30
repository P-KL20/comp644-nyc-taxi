import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("COMP644-NYC-Taxi-Smoke-Test")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("COMP 644 Spark Smoke Test")
    print("=" * 60)
    print(f"Spark version: {spark.version}")
    print(f"Python executable: {sys.executable}")
    print(f"Spark master: {spark.sparkContext.master}")

    test_data = [
        ("Manhattan", 8, 100),
        ("Manhattan", 9, 120),
        ("Queens", 8, 50),
    ]

    df = spark.createDataFrame(
        test_data,
        ["borough", "hour", "pickup_count"],
    )

    print("\nTest DataFrame:")
    df.show()

    row_count = df.count()
    assert row_count == 3, f"Expected 3 rows, got {row_count}"

    print("\nAggregation test:")
    aggregated = (
        df.groupBy("borough")
        .sum("pickup_count")
        .orderBy("borough")
    )

    aggregated.show()

    assert spark.version
    assert spark.sparkContext.master == "local[2]"

    print("\nSMOKE TEST PASSED")
    print("Java + Python + PySpark + Spark DataFrame execution are working.")

    spark.stop()


if __name__ == "__main__":
    main()