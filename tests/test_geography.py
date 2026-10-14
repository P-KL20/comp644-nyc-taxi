from nyc_taxi.geography import enrich_zones


def test_geography_broadcast_enrichment(phase3_spark):
    zones = phase3_spark.createDataFrame(
        [
            (1, "Borough A", "Zone A", "Service A"),
            (2, "Borough B", "Zone B", "Service B"),
        ],
        "LocationID long, Borough string, "
        "Zone string, service_zone string",
    )

    trips = phase3_spark.createDataFrame(
        [(1, 2), (2, 1)],
        "PULocationID long, DOLocationID long",
    )

    result = enrich_zones(trips, zones)

    assert result.count() == 2

    first = result.filter("PULocationID = 1").first()

    assert first.pickup_zone == "Zone A"
    assert first.pickup_borough == "Borough A"
    assert first.dropoff_zone == "Zone B"
    assert first.dropoff_borough == "Borough B"


def test_left_join_preserves_unmatched_trip(phase3_spark):
    zones = phase3_spark.createDataFrame(
        [(1, "A", "Zone A", "Service")],
        "LocationID long, Borough string, "
        "Zone string, service_zone string",
    )

    trips = phase3_spark.createDataFrame(
        [(999, 1)],
        "PULocationID long, DOLocationID long",
    )

    result = enrich_zones(trips, zones).first()

    assert result.PULocationID == 999
    assert result.pickup_zone is None
    assert result.dropoff_zone == "Zone A"