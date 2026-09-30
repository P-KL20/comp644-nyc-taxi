#!/usr/bin/env bash

set -euo pipefail

TLC_TRIP_BASE="${TLC_TRIP_BASE:-https://d37ci6vzurychx.cloudfront.net/trip-data}"
TLC_LOOKUP_URL="${TLC_LOOKUP_URL:-https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv}"
TLC_ZONES_URL="${TLC_ZONES_URL:-https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip}"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

RAW_DIR="$ROOT/data/raw/yellow"
REF_DIR="$ROOT/data/reference"

mkdir -p \
    "$RAW_DIR/2023" \
    "$RAW_DIR/2024" \
    "$RAW_DIR/2025" \
    "$REF_DIR"

download_file() {
    local url="$1"
    local destination="$2"
    local temp="${destination}.part"

    if [ -s "$destination" ]; then
        echo "Already exists: $destination"
        return
    fi

    echo "Downloading: $url"
    wget -c -O "$temp" "$url"
    mv "$temp" "$destination"
}

echo "============================================================"
echo "Downloading NYC TLC Yellow Taxi data"
echo "============================================================"

for year in 2023 2024 2025; do
    for month in $(seq -w 1 12); do

        filename="yellow_tripdata_${year}-${month}.parquet"

        download_file \
            "${TLC_TRIP_BASE}/${filename}" \
            "${RAW_DIR}/${year}/${filename}"

    done
done

echo
echo "============================================================"
echo "Downloading TLC Taxi Zone reference data"
echo "============================================================"

download_file \
    "$TLC_LOOKUP_URL" \
    "$REF_DIR/taxi_zone_lookup.csv"

download_file \
    "$TLC_ZONES_URL" \
    "$REF_DIR/taxi_zones.zip"

ZONE_SHP="$REF_DIR/taxi_zones/taxi_zones/taxi_zones.shp"

if [ -f "$ZONE_SHP" ]; then
    echo "Already extracted: $ZONE_SHP"
else
    mkdir -p "$REF_DIR/taxi_zones"

    unzip \
        "$REF_DIR/taxi_zones.zip" \
        -d "$REF_DIR/taxi_zones"
fi

echo
echo "Download complete."