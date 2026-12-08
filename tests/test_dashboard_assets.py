"""Phase 7 saved-output checks; no Spark session or bulk trip data required."""
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "dashboard" / "data"
DOCS = ROOT / "docs"


def records(path):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))


def test_dashboard_inputs_exist():
    required = [
        "monthly_citywide_pickups.csv", "hourly_citywide_pickups.csv",
        "weekday_hour_pickups.csv", "zone_pickup_totals.csv",
        "borough_pickup_totals.csv", "distance_duration_bands.csv",
        "travel_distribution_summary.csv", "travel_sensitivity_counts.csv",
        "travel_outlier_diagnostics.csv", "pickup_period_distance_duration.csv",
    ]
    for filename in required:
        assert (DATA / filename).is_file(), filename
    for filename in [
        "phase5_kmeans_scores.csv", "phase5_cluster_summary.csv",
        "phase5_zone_clusters.csv", "phase5_demand_metrics.csv",
    ]:
        assert (DOCS / filename).is_file(), filename


def test_dashboard_pickup_reconciliation():
    monthly = records(DATA / "monthly_citywide_pickups.csv")
    zones = records(DATA / "zone_pickup_totals.csv")
    assert len(monthly) == 36
    assert len(zones) == 265
    assert round(sum(float(row["total_pickups"]) for row in monthly)) == 128_202_394
    assert round(sum(float(row["total_pickups"]) for row in zones)) == 128_202_394


def test_dashboard_model_and_clustering_evidence():
    metrics = records(DOCS / "phase5_demand_metrics.csv")
    scores = records(DOCS / "phase5_kmeans_scores.csv")
    clusters = records(DOCS / "phase5_zone_clusters.csv")
    assert {row["period"] for row in metrics} == {"validation_2024H2", "test_2025"}
    assert len(metrics) == 6
    assert len(clusters) == 265
    assert max(scores, key=lambda r: float(r["silhouette"]))["k"] == "3"
    validation = [row for row in metrics if row["period"] == "validation_2024H2"]
    assert min(validation, key=lambda r: float(r["mae"]))["model"] == "historical_baseline"
