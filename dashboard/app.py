"""NYC Yellow Taxi Demand and Travel-Time Analytics Dashboard.

Presents precomputed analytical results without loading the full trip dataset or executing Spark jobs.
"""
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
TABLES = ROOT / "dashboard" / "data"
ASSETS = ROOT / "dashboard" / "assets"
DOCS = ROOT / "docs"

st.set_page_config(page_title="COMP 644 | NYC Taxi Analytics", page_icon="🚕", layout="wide")


@st.cache_data(show_spinner=False)
def load_csv(path: str) -> pd.DataFrame:
    file = Path(path)
    if not file.is_file():
        raise FileNotFoundError(f"Missing dashboard input: {file}")
    return pd.read_csv(file)


def source_csv(filename: str, docs: bool = False) -> pd.DataFrame:
    return load_csv(str((DOCS if docs else TABLES) / filename))


try:
    monthly = source_csv("monthly_citywide_pickups.csv")
    hourly = source_csv("hourly_citywide_pickups.csv")
    weekday_hours = source_csv("weekday_hour_pickups.csv")
    zones = source_csv("zone_pickup_totals.csv")
    boroughs = source_csv("borough_pickup_totals.csv")
    durations = source_csv("travel_distribution_summary.csv")
    distance_bands = source_csv("distance_duration_bands.csv")
    sensitivity = source_csv("travel_sensitivity_counts.csv")
    outliers = source_csv("travel_outlier_diagnostics.csv")
    period_duration = source_csv("pickup_period_distance_duration.csv")
    scores = source_csv("phase5_kmeans_scores.csv", docs=True)
    cluster_summary = source_csv("phase5_cluster_summary.csv", docs=True)
    zone_clusters = source_csv("phase5_zone_clusters.csv", docs=True)
    model_metrics = source_csv("phase5_demand_metrics.csv", docs=True)
except (FileNotFoundError, pd.errors.EmptyDataError) as exc:
    st.error(str(exc))
    st.info("Restore the tracked dashboard/data CSVs and Phase 5 docs CSVs; see README.")
    st.stop()

monthly["pickup_month"] = pd.to_datetime(monthly["pickup_month"])
monthly["year"] = monthly["pickup_month"].dt.year
monthly = monthly.sort_values("pickup_month")
weekday_hours["day_of_week"] = weekday_hours["day_of_week"].astype(int)
weekday_hours["hour_of_day"] = weekday_hours["hour_of_day"].astype(int)

# The dashboard is a presentation layer, not an analytical recomputation pipeline.
expected_pickups = 128_202_394
observed_monthly = round(float(monthly["total_pickups"].sum()))
observed_zone = round(float(zones["total_pickups"].sum()))
if observed_monthly != expected_pickups or observed_zone != expected_pickups:
    st.error("Data-integrity check failed: saved monthly and zone pickup totals differ from the verified Phase 3 total.")
    st.stop()

st.title("NYC Yellow Taxi Demand & Travel-Time Analysis")
st.caption("COMP 644 | Phone Pyae Zaw & Joey Soliman | 2023–2025")
st.info("Demand is measured as recorded Yellow Taxi pickups. The analysis uses historical trip records.")

overview, demand, travel, ml, streaming = st.tabs([
    "Overview", "Demand Patterns", "Travel-Time", "Machine Learning", "Streaming Replay"
])

with overview:
    st.subheader("Project coverage")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Raw trip records", "128,202,548")
    c2.metric("Demand-eligible pickups", f"{observed_monthly:,}")
    c3.metric("Reference zone IDs", f"{len(zones):,}")
    c4.metric("Zone-hour records", "6,970,560")
    st.caption("Dataset coverage and validated analytical record counts.")
    st.subheader("Monthly pickup activity")
    st.line_chart(monthly, x="pickup_month", y="average_daily_pickups", width="stretch")
    st.caption("Average daily observed pickups within each month; the denominator accounts for month length.")
    st.subheader("Storage and compute architecture")
    st.markdown("**Raw Parquet → PySpark cleaning and validation → Partitioned Parquet → Analytical datasets → Data analysis, machine learning and streaming → Dashboard**")
    st.caption("Large-scale processing is performed using Spark. The dashboard presents precomputed analytical results.")

with demand:
    st.subheader("Monthly demand by year")
    year = st.selectbox("Select a year for the monthly chart", sorted(monthly["year"].unique().tolist()))
    subset = monthly.loc[monthly["year"] == year]
    st.line_chart(subset, x="pickup_month", y="average_daily_pickups", width="stretch")
    st.caption("Year selection affects the monthly chart only. Other tables below are aggregated across all three years.")

    st.subheader("Average hourly pickups across 2023–2025")
    st.line_chart(hourly.sort_values("hour_of_day"), x="hour_of_day", y="average_pickups", width="stretch")
    days = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    selected_day = st.selectbox("Select day of week (all-years averages)", days)
    day_rows = weekday_hours.loc[weekday_hours["day_of_week"] == days.index(selected_day)]
    st.bar_chart(day_rows.sort_values("hour_of_day"), x="hour_of_day", y="average_pickups", width="stretch")
    st.subheader("Weekly and hourly demand patterns")

    heatmap_file = ASSETS / "weekday_hour_pickups_heatmap.png"

    if heatmap_file.is_file():
        st.image(
            str(heatmap_file),
            caption="Average pickup activity by weekday and hour, 2023–2025",
            width="stretch",
        )

    st.subheader("Pickup geography (all years)")
    st.bar_chart(boroughs, x="borough_category", y="total_pickups", width="stretch")
    selected_borough = st.selectbox("Filter the Taxi Zone table by borough/category", ["All"] + sorted(zones["borough_category"].dropna().unique().tolist()))
    visible_zones = zones if selected_borough == "All" else zones.loc[zones["borough_category"] == selected_borough]
    st.dataframe(visible_zones[["PULocationID", "zone_label", "borough_category", "total_pickups", "pickup_share_pct"]].sort_values("total_pickups", ascending=False), hide_index=True, width="stretch")
    map_file = ASSETS / "pickup_geography.png"
    if map_file.is_file():
        st.image(str(map_file), caption="Geographic distribution of Yellow Taxi pickups, 2023–2025 (independent of the borough filter)", width="stretch")

with travel:
    st.subheader("Trip duration and distance")
    st.caption("Travel statistics use travel-eligible recorded trips, not the complete demand-eligible population.")
    st.caption("Travel-time statistics cover 124,713,271 eligible trips.")
    st.dataframe(durations[["metric", "eligible_trips", "approximate_p50", "approximate_p90", "approximate_p99", "maximum"]], hide_index=True, width="stretch")
    st.caption("Quantiles are approximate. Extreme positive values are retained and investigated, not interpreted as typical trips.")
    st.subheader("Trip duration by trip-distance band")
    ordered = distance_bands.sort_values("band_order").copy()
    ordered["distance_band"] = (
        (ordered["band_order"] + 1).astype(str)
        + ". "
        + ordered["distance_band_miles"]
    )
    left, right = st.columns(2)
    with left:
        st.markdown("**Median duration (minutes)**")
        st.bar_chart(
            ordered,
            x="distance_band",
            y="approximate_median_minutes",
            width="stretch",
        )
    with right:
        st.markdown("**90th-percentile duration (minutes)**")
        st.bar_chart(
            ordered,
            x="distance_band",
            y="approximate_p90_minutes",
            width="stretch",
        )
    st.subheader("Weekday travel-duration comparison by period and distance")
    periods = sorted(period_duration["period"].unique().tolist())
    selected_period = st.selectbox("Select a weekday pickup period", periods)
    p = period_duration.loc[
        period_duration["period"] == selected_period
    ].sort_values("band_order").copy()
    p["distance_band"] = (
        (p["band_order"] + 1).astype(str)
        + ". "
        + p["distance_band_miles"]
    )
    left, right = st.columns(2)
    with left:
        st.markdown("**Median duration (minutes)**")
        st.bar_chart(
            p,
            x="distance_band",
            y="approximate_median_minutes",
            width="stretch",
        )
    with right:
        st.markdown("**90th-percentile duration (minutes)**")
        st.bar_chart(
            p,
            x="distance_band",
            y="approximate_p90_minutes",
            width="stretch",
        )
    st.subheader("Outlier and sensitivity evidence")
    st.dataframe(outliers, hide_index=True, width="stretch")
    st.dataframe(sensitivity, hide_index=True, width="stretch")
    st.caption("Sensitivity scenarios are exploratory comparisons, not changes made to the validated curated data.")
    distribution_file = ASSETS / "travel_distributions.png"
    if distribution_file.is_file():
        st.image(str(distribution_file), caption="Trip distance, duration, and average trip speed distributions", width="stretch")

with ml:
    st.subheader("K-Means taxi-zone clustering")
    st.line_chart(scores.sort_values("k"), x="k", y="silhouette", width="stretch")
    st.caption("K = 3 has the highest recorded silhouette among the evaluated K = 2–6 choices. Clusters are descriptive, not a 2025 prediction input.")
    st.dataframe(cluster_summary.sort_values("cluster"), hide_index=True, width="stretch")
    cluster_choice = st.selectbox("Inspect the taxi zones assigned to a cluster", sorted(zone_clusters["cluster"].unique().tolist()))
    filtered_clusters = zone_clusters.loc[zone_clusters["cluster"] == cluster_choice]
    st.dataframe(filtered_clusters[["PULocationID", "pickup_borough", "pickup_zone", "total_pickups", "mean_hourly_pickups", "median_trip_duration_minutes"]].sort_values("total_pickups", ascending=False), hide_index=True, width="stretch")

    st.subheader("One-hour-ahead observed pickup prediction")
    st.caption("Chronological train/validation/test evaluation; the preferred method is selected on validation MAE, not 2025 test performance.")
    st.caption("Rolling one-hour-ahead evaluation assumes observed pickup counts through the previous hour are available.")
    split = st.radio("Evaluation period", ["validation_2024H2", "test_2025"], horizontal=True, format_func=lambda s: "2024 H2 validation" if s.startswith("validation") else "2025 held-out test")
    selected = model_metrics.loc[model_metrics["period"] == split]
    st.dataframe(selected[["model", "rows", "mae", "rmse", "rf_train_percent"]], hide_index=True, width="stretch")
    left, right = st.columns(2)
    with left:
        st.markdown("**Mean Absolute Error (MAE)**")
        st.bar_chart(
            selected,
            x="model",
            y="mae",
            width="stretch",
        )
    with right:
        st.markdown("**Root Mean Squared Error (RMSE)**")
        st.bar_chart(
            selected,
            x="model",
            y="rmse",
            width="stretch",
        )
    st.caption(
        "Both metrics are measured in pickups per zone-hour. "
        "Lower values indicate smaller prediction errors."
    )
    st.caption("The historical-average baseline achieved the lowest validation MAE. Random Forest achieved the lowest 2025 test MAE among the three reported configurations.")


with streaming:
    st.subheader("Historical Streaming Simulation")
    st.caption("Historical Yellow Taxi records are replayed incrementally to simulate arriving pickup events.")
    c1, c2, c3 = st.columns(3)
    c1.metric("Replay date", "2024-01-15")
    c2.metric("Processed pickups", "77,033")
    c3.metric("Nonzero zone-hours", "2,236")
    st.subheader("Streaming Architecture")
    st.markdown("**Historical Parquet files → File producer → Spark Structured Streaming → Hourly pickup aggregation → Output and checkpoint**")
    st.write("The simulation uses 24 hourly Parquet files. Spark processes incoming records and aggregates pickup counts by Taxi Zone and one-hour event-time window.")
    st.subheader("Validation Results")
    st.success("The streaming results matched the historical batch aggregation exactly.")
    st.write("Restarting the streaming application using the existing checkpoint preserved the verified output without duplicating the previously processed records.")
    st.caption("This section presents recorded results from a bounded historical replay. It does not launch a live streaming job.")

st.divider()
st.caption("Data source: NYC Taxi & Limousine Commission, Yellow Taxi Trip Records, 2023–2025. Results are descriptive and predictive, not causal.")