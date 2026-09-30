import csv
import hashlib
import json
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[1]

RAW_DIR = ROOT / "data" / "raw" / "yellow"
ZONE_LOOKUP = ROOT / "data" / "reference" / "taxi_zone_lookup.csv"
ZONE_ARCHIVE = ROOT / "data" / "reference" / "taxi_zones.zip"

MANIFEST_PATH = ROOT / "docs" / "data_manifest.csv"
SCHEMA_REPORT_PATH = ROOT / "docs" / "schema_audit.md"

FILE_PATTERN = re.compile(
    r"yellow_tripdata_(\d{4})-(\d{2})\.parquet"
)


def main():
    trip_base = os.environ.get(
        "TLC_TRIP_BASE",
        "https://d37ci6vzurychx.cloudfront.net/trip-data",
    )

    parquet_files = sorted(RAW_DIR.glob("*/*.parquet"))

    if len(parquet_files) != 36:
        raise RuntimeError(
            f"Expected 36 Yellow Taxi files, found {len(parquet_files)}."
        )

    if not ZONE_LOOKUP.exists():
        raise RuntimeError(
            f"Taxi Zone lookup is missing: {ZONE_LOOKUP}"
        )

    if not ZONE_ARCHIVE.exists():
        raise RuntimeError(
            f"Taxi Zone geographic archive is missing: {ZONE_ARCHIVE}"
        )

    spark = (
        SparkSession.builder
        .appName("COMP644-Phase1-Raw-Audit")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    records = []
    schema_variants = defaultdict(
        lambda: {
            "fields": None,
            "files": [],
        }
    )

    total_rows = 0
    total_bytes = 0

    print("=" * 72)
    print("COMP 644 - Phase 1 Raw Data Audit")
    print("=" * 72)

    for index, path in enumerate(parquet_files, start=1):

        match = FILE_PATTERN.fullmatch(path.name)

        if match is None:
            raise RuntimeError(
                f"Unexpected raw filename: {path.name}"
            )

        year = int(match.group(1))
        month = int(match.group(2))

        print(
            f"[{index:02d}/36] Inspecting "
            f"{year}-{month:02d}: {path.name}"
        )

        df = spark.read.parquet(str(path))

        row_count = df.count()
        column_count = len(df.columns)
        size_bytes = path.stat().st_size

        fields = [
            {
                "name": field.name,
                "type": field.dataType.simpleString(),
                "nullable": field.nullable,
            }
            for field in df.schema.fields
        ]

        schema_json = json.dumps(
            fields,
            sort_keys=True,
        )

        schema_signature = hashlib.sha256(
            schema_json.encode("utf-8")
        ).hexdigest()[:12]

        schema_variants[schema_signature]["fields"] = fields
        schema_variants[schema_signature]["files"].append(
            str(path.relative_to(ROOT))
        )

        records.append(
            {
                "dataset": "NYC TLC Yellow Taxi",
                "year": year,
                "month": f"{month:02d}",
                "file_name": path.name,
                "relative_path": str(path.relative_to(ROOT)),
                "source_url": f"{trip_base}/{path.name}",
                "size_bytes": size_bytes,
                "row_count": row_count,
                "column_count": column_count,
                "schema_signature": schema_signature,
            }
        )

        total_rows += row_count
        total_bytes += size_bytes

    zone_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(ZONE_LOOKUP))
    )

    zone_row_count = zone_df.count()

    zone_fields = [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in zone_df.schema.fields
    ]

    MANIFEST_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with MANIFEST_PATH.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:

        fieldnames = [
            "dataset",
            "year",
            "month",
            "file_name",
            "relative_path",
            "source_url",
            "size_bytes",
            "row_count",
            "column_count",
            "schema_signature",
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            lineterminator="\n",
        )

        writer.writeheader()
        writer.writerows(records)

    with SCHEMA_REPORT_PATH.open(
        "w",
        encoding="utf-8",
    ) as file:

        generated = datetime.now(
            timezone.utc
        ).isoformat()

        file.write("# Phase 1 Raw Schema Audit\n\n")

        file.write(
            f"Generated (UTC): {generated}\n\n"
        )

        file.write("## Raw Dataset Summary\n\n")
        file.write(
            f"- Raw Yellow Taxi files: {len(records)}\n"
        )
        file.write(
            f"- Total raw size in bytes: {total_bytes}\n"
        )
        file.write(
            f"- Total raw trip rows: {total_rows}\n"
        )
        file.write(
            f"- Distinct raw schema variants: "
            f"{len(schema_variants)}\n\n"
        )

        for number, (
            signature,
            info,
        ) in enumerate(
            sorted(schema_variants.items()),
            start=1,
        ):

            file.write(
                f"## Schema Variant {number}\n\n"
            )

            file.write(
                f"- Signature: `{signature}`\n"
            )
            file.write(
                f"- Number of files: "
                f"{len(info['files'])}\n\n"
            )

            file.write("### Files\n\n")

            for file_path in info["files"]:
                file.write(
                    f"- `{file_path}`\n"
                )

            file.write("\n### Columns\n\n")
            file.write(
                "| Column | Spark Type | Nullable |\n"
            )
            file.write(
                "|---|---|---|\n"
            )

            for field in info["fields"]:
                file.write(
                    f"| `{field['name']}` "
                    f"| `{field['type']}` "
                    f"| {field['nullable']} |\n"
                )

            file.write("\n")

        file.write(
            "## Taxi Zone Lookup Audit\n\n"
        )

        file.write(
            f"- Lookup rows: {zone_row_count}\n"
        )
        file.write(
            f"- Lookup columns: "
            f"{len(zone_fields)}\n\n"
        )

        file.write(
            "| Column | Spark Type | Nullable |\n"
        )
        file.write(
            "|---|---|---|\n"
        )

        for field in zone_fields:
            file.write(
                f"| `{field['name']}` "
                f"| `{field['type']}` "
                f"| {field['nullable']} |\n"
            )

    spark.stop()

    print()
    print("=" * 72)
    print("RAW AUDIT COMPLETE")
    print("=" * 72)
    print(f"Files audited: {len(records)}")
    print(f"Total raw size (bytes): {total_bytes}")
    print(f"Total raw rows: {total_rows}")
    print(
        f"Schema variants: {len(schema_variants)}"
    )
    print(
        f"Taxi Zone lookup rows: {zone_row_count}"
    )
    print(f"Manifest: {MANIFEST_PATH}")
    print(
        f"Schema report: {SCHEMA_REPORT_PATH}"
    )


if __name__ == "__main__":
    main()