"""Windows Phase 4 EDA on persisted Parquet using DuckDB.

Shared by the explanatory notebook and scripts/04_run_eda.py.
Source data is read only; generated tables and figures go under outputs/.
Candidate restrictions are diagnostic comparisons, not adopted cleaning rules.
"""

from pathlib import Path
import duckdb
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns


def _display_table(value):
    print(value.to_string(index=False))


def _finish_figure(fig, show):
    if show:
        plt.show()
    else:
        plt.close(fig)


def connect_data(ROOT, *, display=_display_table, show=False):
    """Verify analytical dataset schemas and record counts."""
    ROOT = Path(ROOT).resolve()
    (ROOT / "outputs" / "tables").mkdir(parents=True, exist_ok=True)
    (ROOT / "outputs" / "figures").mkdir(parents=True, exist_ok=True)
    sns.set_theme(style="whitegrid")
    con = duckdb.connect()
    con.execute("SET memory_limit = '1GB'")
    con.execute("SET threads = 4")
    for name in ["zone_hour_demand", "trip_features"]:
        pattern = (ROOT / "data" / "analytical" / name / "**" / "*.parquet").as_posix()
        con.read_parquet(pattern, hive_partitioning=True).create_view(name)

    for name in ["zone_hour_demand", "trip_features"]:
        print(name)
        display(con.sql(f"DESCRIBE {name}").df())
    display(con.sql("SELECT * FROM zone_hour_demand LIMIT 5").df())
    return con

def verify_demand(con, *, display=_display_table, show=False):
    """Check the demand and trip totals."""
    verification = con.sql("""
    SELECT count(*) AS zone_hours, sum(pickup_count) AS total_pickups,
           count(DISTINCT PULocationID) AS zones,
           count(*) FILTER (WHERE pickup_count = 0) AS zero_pickup_hours,
           min(pickup_hour) AS first_hour, max(pickup_hour) AS last_hour
    FROM zone_hour_demand
    """).df()
    display(verification)
    expected = {"zone_hours": 6970560, "total_pickups": 128202394, "zones": 265, "zero_pickup_hours": 3591988}
    for key, value in expected.items():
        assert verification.loc[0, key] == value, f"Analytical dataset mismatch: {key}"

    assert verification.loc[0, "first_hour"] == pd.Timestamp("2023-01-01 00:00:00"), "Unexpected first hour"
    assert verification.loc[0, "last_hour"] == pd.Timestamp("2025-12-31 23:00:00"), "Unexpected last hour"
    return verification

def verify_trips(con, *, display=_display_table, show=False):
    """Verify trip and eligibility totals against validated counts."""
    trip_check = con.sql("""
    SELECT count(*) AS trips,
           count(*) FILTER (WHERE is_demand_eligible) AS demand_eligible,
           count(*) FILTER (WHERE is_travel_eligible) AS travel_eligible
    FROM trip_features
    """).df()
    display(trip_check)
    assert tuple(trip_check.iloc[0]) == (128202541, 128202394, 124713271), "Trip count reconciliation mismatch"
    return trip_check

def analyze_hourly(con, ROOT, verification, *, display=_display_table, show=False):
    """Step 2: Average citywide pickups by hour of day."""
    hourly = con.sql("""
    WITH city_hours AS (
        SELECT pickup_hour, hour_of_day, sum(pickup_count) AS pickups
        FROM zone_hour_demand
        GROUP BY pickup_hour, hour_of_day
    )
    SELECT hour_of_day,
           count(*) AS calendar_hours,
           sum(pickups) AS total_pickups,
           avg(pickups) AS average_pickups
    FROM city_hours
    GROUP BY hour_of_day
    ORDER BY hour_of_day
    """).df()

    expected_days = (pd.Timestamp("2026-01-01") - pd.Timestamp("2023-01-01")).days
    assert hourly["hour_of_day"].tolist() == list(range(24)), "Missing hour-of-day group"
    assert hourly["calendar_hours"].eq(expected_days).all(), "Unexpected averaging denominator"
    assert hourly["total_pickups"].sum() == verification.loc[0, "total_pickups"], "Pickup totals differ"
    display(hourly.round({"average_pickups": 1}))

    peak = hourly.loc[hourly["average_pickups"].idxmax()]
    quiet = hourly.loc[hourly["average_pickups"].idxmin()]
    print(f"Highest average: {int(peak.hour_of_day):02d}:00–{int(peak.hour_of_day)+1:02d}:00, "
          f"{peak.average_pickups:,.1f} pickups per citywide hour")
    print(f"Lowest average: {int(quiet.hour_of_day):02d}:00–{int(quiet.hour_of_day)+1:02d}:00, "
          f"{quiet.average_pickups:,.1f} pickups per citywide hour")

    fig, ax = plt.subplots(figsize=(11, 5))
    ax.plot(hourly["hour_of_day"], hourly["average_pickups"], marker="o", color="#24689b")
    for row, label, color, offset in [(peak, "Highest", "#ad4b16", -42),
                                      (quiet, "Lowest", "#26734d", 24)]:
        ax.scatter(row.hour_of_day, row.average_pickups, color=color, zorder=3)
        ax.annotate(f"{label}: {int(row.hour_of_day):02d}:00, {row.average_pickups:,.0f}",
                    xy=(row.hour_of_day, row.average_pickups), xytext=(0, offset),
                    textcoords="offset points", ha="center", color=color,
                    arrowprops={"arrowstyle": "-", "color": color})
    ax.set(xlabel="Hour of day (interval start; nominal local time)",
           ylabel="Average recorded pickups per citywide hour",
           title="NYC Yellow Taxi pickups by hour of day, 2023–2025",
           xticks=range(24), xlim=(-0.5, 23.5), ylim=(0, hourly.average_pickups.max() * 1.18))
    ax.yaxis.set_major_formatter(plt.matplotlib.ticker.StrMethodFormatter("{x:,.0f}"))
    fig.text(0.5, 0.015, "Mean across 1,096 days; all 265 zones included. Source: validated zone-hour demand dataset.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))

    (ROOT / "outputs" / "tables").mkdir(parents=True, exist_ok=True)
    (ROOT / "outputs" / "figures").mkdir(parents=True, exist_ok=True)
    hourly.to_csv(ROOT / "outputs" / "tables" / "hourly_citywide_pickups.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "hourly_citywide_pickups.png", dpi=300)
    _finish_figure(fig, show)
    return hourly

def analyze_weekday_weekend(con, ROOT, hourly, *, display=_display_table, show=False):
    """Step 3: Weekday and weekend hourly pickup patterns."""
    weekday_weekend = con.sql("""
    WITH city_hours AS (
        SELECT pickup_hour, hour_of_day, is_weekend, sum(pickup_count) AS pickups
        FROM zone_hour_demand
        GROUP BY pickup_hour, hour_of_day, is_weekend
    )
    SELECT is_weekend, hour_of_day, count(*) AS calendar_hours,
           sum(pickups) AS total_pickups, avg(pickups) AS average_pickups
    FROM city_hours
    GROUP BY is_weekend, hour_of_day
    ORDER BY is_weekend, hour_of_day
    """).df()
    weekday_weekend["day_type"] = weekday_weekend["is_weekend"].map({False: "Weekday", True: "Weekend"})

    calendar = pd.date_range("2023-01-01", "2025-12-31", freq="D")
    expected_days_by_type = {False: int((calendar.dayofweek < 5).sum()),
                             True: int((calendar.dayofweek >= 5).sum())}
    assert len(weekday_weekend) == 48, "Expected 24 hourly groups for each day type"
    for is_weekend, days in expected_days_by_type.items():
        group = weekday_weekend.loc[weekday_weekend["is_weekend"].eq(is_weekend)]
        assert group["hour_of_day"].tolist() == list(range(24)), "Missing hourly group"
        assert group["calendar_hours"].eq(days).all(), "Unexpected group denominator"
    recombined = weekday_weekend.groupby("hour_of_day")[["total_pickups", "calendar_hours"]].sum()
    assert (recombined["total_pickups"].to_numpy() == hourly["total_pickups"].to_numpy()).all(), "Hourly totals differ"
    assert (recombined["calendar_hours"].to_numpy() == hourly["calendar_hours"].to_numpy()).all(), "Hourly denominators differ"

    display(weekday_weekend[["day_type", "hour_of_day", "calendar_hours", "average_pickups"]]
            .round({"average_pickups": 1}))
    for label in ["Weekday", "Weekend"]:
        group = weekday_weekend.loc[weekday_weekend["day_type"].eq(label)]
        peak_row = group.loc[group["average_pickups"].idxmax()]
        print(f"{label}: {int(peak_row.calendar_hours)} days; peak starts at "
              f"{int(peak_row.hour_of_day):02d}:00 with {peak_row.average_pickups:,.1f} pickups")

    fig, ax = plt.subplots(figsize=(11, 5))
    for label, color in [("Weekday", "#24689b"), ("Weekend", "#ad4b16")]:
        group = weekday_weekend.loc[weekday_weekend["day_type"].eq(label)]
        ax.plot(group["hour_of_day"], group["average_pickups"], marker="o", label=label, color=color)
    ax.set(xlabel="Hour of day (interval start; nominal local time)",
           ylabel="Average recorded pickups per citywide hour",
           title="NYC Yellow Taxi hourly pickups: weekdays and weekends, 2023–2025",
           xticks=range(24), xlim=(-0.5, 23.5), ylim=(0, weekday_weekend.average_pickups.max() * 1.12))
    ax.yaxis.set_major_formatter(plt.matplotlib.ticker.StrMethodFormatter("{x:,.0f}"))
    ax.legend(title="Calendar day type")
    fig.text(0.5, 0.015,
             f"Mean across {expected_days_by_type[False]:,} weekdays / {expected_days_by_type[True]:,} weekend days; all 265 zones included.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    weekday_weekend.to_csv(ROOT / "outputs" / "tables" / "weekday_weekend_hourly_pickups.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "weekday_weekend_hourly_pickups.png", dpi=300)
    _finish_figure(fig, show)
    return weekday_weekend

def analyze_day_hour(con, ROOT, hourly, weekday_weekend, *, display=_display_table, show=False):
    """Step 4: Day-of-week by hour heatmap."""
    day_hour = con.sql("""
    WITH city_hours AS (
        SELECT pickup_hour, day_of_week, hour_of_day, sum(pickup_count) AS pickups
        FROM zone_hour_demand
        GROUP BY pickup_hour, day_of_week, hour_of_day
    )
    SELECT day_of_week, hour_of_day, count(*) AS calendar_hours,
           sum(pickups) AS total_pickups, avg(pickups) AS average_pickups
    FROM city_hours
    GROUP BY day_of_week, hour_of_day
    ORDER BY day_of_week, hour_of_day
    """).df()

    day_names = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
    calendar = pd.date_range("2023-01-01", "2025-12-31", freq="D")
    assert len(day_hour) == 7 * 24, "Expected all 168 day-hour combinations"
    for day in range(7):
        group = day_hour.loc[day_hour["day_of_week"].eq(day)]
        assert group["hour_of_day"].tolist() == list(range(24)), "Missing hour within weekday"
        assert group["calendar_hours"].eq(int((calendar.dayofweek == day).sum())).all(), "Unexpected weekday denominator"
    recombined = day_hour.groupby("hour_of_day")[["total_pickups", "calendar_hours"]].sum()
    assert (recombined["total_pickups"].to_numpy() == hourly["total_pickups"].to_numpy()).all(), "Hourly pickup totals differ"
    assert (recombined["calendar_hours"].to_numpy() == hourly["calendar_hours"].to_numpy()).all(), "Hourly denominators differ"
    # Reconcile the finer weekday groups to the preceding weekday/weekend comparison.
    regrouped = day_hour.assign(is_weekend=day_hour["day_of_week"].ge(5)).groupby(
        ["is_weekend", "hour_of_day"])[["total_pickups", "calendar_hours"]].sum()
    previous = weekday_weekend.set_index(["is_weekend", "hour_of_day"]).sort_index()
    assert regrouped.equals(previous[["total_pickups", "calendar_hours"]]), "Day-type totals differ"

    heatmap_values = day_hour.pivot(index="day_of_week", columns="hour_of_day", values="average_pickups")
    heatmap_values.index = day_names
    fig, ax = plt.subplots(figsize=(13, 5.5))
    sns.heatmap(heatmap_values, ax=ax, cmap="YlOrRd", vmin=0,
                cbar_kws={"label": "Average recorded pickups per citywide hour"},
                linewidths=0.3, linecolor="white")
    ax.set(title="NYC Yellow Taxi pickups by weekday and hour, 2023–2025",
           xlabel="Hour of day (interval start; nominal local time)", ylabel="Calendar weekday")
    ax.tick_params(axis="y", rotation=0)
    ax.tick_params(axis="x", rotation=0)
    fig.text(0.5, 0.015, "Each square averages 156 or 157 calendar dates; all 265 zones and zero-count hours included.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    day_hour.to_csv(ROOT / "outputs" / "tables" / "weekday_hour_pickups.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "weekday_hour_pickups_heatmap.png", dpi=300)
    _finish_figure(fig, show)

    # Display the busiest hour within each weekday, with its averaging denominator.
    daily_peaks = day_hour.loc[day_hour.groupby("day_of_week")["average_pickups"].idxmax()].copy()
    daily_peaks["weekday"] = daily_peaks["day_of_week"].map(dict(enumerate(day_names)))
    display(daily_peaks[["weekday", "hour_of_day", "calendar_hours", "average_pickups"]]
            .round({"average_pickups": 1}))
    return day_hour

def analyze_monthly(con, ROOT, verification, hourly, *, display=_display_table, show=False):
    """Step 5: Monthly pickup trends."""
    monthly = con.sql("""
    WITH city_hours AS (
        SELECT pickup_hour, sum(pickup_count) AS pickups
        FROM zone_hour_demand
        GROUP BY pickup_hour
    )
    SELECT date_trunc('month', pickup_hour) AS pickup_month,
           count(*) AS calendar_hours,
           count(DISTINCT CAST(pickup_hour AS DATE)) AS calendar_days,
           sum(pickups) AS total_pickups
    FROM city_hours
    GROUP BY date_trunc('month', pickup_hour)
    ORDER BY pickup_month
    """).df()
    monthly["pickup_month"] = pd.to_datetime(monthly["pickup_month"])
    monthly["average_daily_pickups"] = monthly["total_pickups"] / monthly["calendar_days"]

    expected_months = pd.date_range("2023-01-01", "2025-12-01", freq="MS")
    assert monthly["pickup_month"].tolist() == expected_months.tolist(), "Expected all 36 months in order"
    assert (monthly["calendar_days"].to_numpy() == expected_months.days_in_month).all(), "Incomplete calendar days"
    assert (monthly["calendar_hours"] == monthly["calendar_days"] * 24).all(), "Incomplete nominal calendar hours"
    assert monthly["total_pickups"].sum() == verification.loc[0, "total_pickups"], "Monthly pickup totals differ"
    assert monthly["calendar_hours"].sum() == hourly["calendar_hours"].sum(), "Monthly hour totals differ"
    display(monthly.round({"average_daily_pickups": 1}))

    for metric in ["total_pickups", "average_daily_pickups"]:
        for label, index in [("Highest", monthly[metric].idxmax()), ("Lowest", monthly[metric].idxmin())]:
            row = monthly.loc[index]
            print(f"{label} {metric}: {row.pickup_month:%Y-%m}, {row[metric]:,.1f}")

    from matplotlib import dates as mdates
    from matplotlib.ticker import StrMethodFormatter
    fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
    for ax, metric, ylabel, color in [
        (axes[0], "total_pickups", "Total recorded pickups", "#24689b"),
        (axes[1], "average_daily_pickups", "Average recorded pickups per day", "#ad4b16")
    ]:
        ax.plot(monthly["pickup_month"], monthly[metric], marker="o", markersize=4, color=color)
        ax.set_ylabel(ylabel)
        ax.set_ylim(0, monthly[metric].max() * 1.12)
        ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        for boundary in ["2024-01-01", "2025-01-01"]:
            ax.axvline(pd.Timestamp(boundary), color="gray", linestyle="--", linewidth=0.8)
    axes[0].set_title("NYC Yellow Taxi monthly pickup trends, 2023–2025")
    axes[1].set_xlabel("Pickup calendar month")
    axes[1].xaxis.set_major_locator(mdates.MonthLocator(bymonth=[1, 4, 7, 10]))
    axes[1].xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
    plt.setp(axes[1].get_xticklabels(), rotation=30, ha="right")
    fig.text(0.5, 0.015, "All 265 zones included. Daily average = monthly pickups / calendar days; nominal hours retained.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    monthly.to_csv(ROOT / "outputs" / "tables" / "monthly_citywide_pickups.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "monthly_citywide_pickups.png", dpi=300)
    _finish_figure(fig, show)
    return monthly

def analyze_geography(con, ROOT, monthly, verification, *, display=_display_table, show=False):
    """Step 6: Pickup geography by Taxi Zone and borough."""
    lookup = pd.read_csv(ROOT / "data" / "reference" / "taxi_zone_lookup.csv")
    assert len(lookup) == 265, "Unexpected lookup size"
    assert lookup["LocationID"].notna().all() and lookup["LocationID"].is_unique, "Invalid lookup keys"
    print("Reference rows with missing labels or special borough categories:")
    display(lookup.loc[lookup["Zone"].isna() | lookup["Borough"].isna()
                       | lookup["Borough"].isin(["EWR", "Unknown"])])

    zone_totals = con.sql("""
    SELECT PULocationID, count(*) AS calendar_hours, sum(pickup_count) AS total_pickups
    FROM zone_hour_demand
    GROUP BY PULocationID
    ORDER BY PULocationID
    """).df()
    assert len(zone_totals) == 265, "Unexpected number of pickup zones"
    assert zone_totals["calendar_hours"].eq(int(monthly["calendar_hours"].sum())).all(), "Unequal zone exposure"
    zone_pickups = zone_totals.merge(lookup, left_on="PULocationID", right_on="LocationID",
                                    how="left", validate="one_to_one", indicator=True)
    assert zone_pickups["_merge"].eq("both").all(), "Unmatched zone ID"
    zone_pickups = zone_pickups.drop(columns="_merge")
    zone_pickups["zone_label"] = zone_pickups["Zone"].fillna("Missing zone label")
    zone_pickups.loc[zone_pickups["PULocationID"].eq(264) & zone_pickups["Zone"].isna(), "zone_label"] = "Unknown (ID 264)"
    zone_pickups["borough_category"] = zone_pickups["Borough"].fillna("Missing borough label")
    zone_pickups.loc[zone_pickups["PULocationID"].eq(265) & zone_pickups["Borough"].isna(), "borough_category"] = "Outside of NYC"
    all_pickups = verification.loc[0, "total_pickups"]
    zone_pickups["pickup_share_pct"] = 100 * zone_pickups["total_pickups"] / all_pickups
    zone_pickups = zone_pickups.sort_values(["total_pickups", "PULocationID"], ascending=[False, True])
    borough_pickups = zone_pickups.groupby("borough_category", as_index=False).agg(
        total_pickups=("total_pickups", "sum"), zones=("PULocationID", "count"))
    borough_pickups["pickup_share_pct"] = 100 * borough_pickups["total_pickups"] / all_pickups
    borough_pickups = borough_pickups.sort_values("total_pickups", ascending=False)
    assert zone_pickups["total_pickups"].sum() == all_pickups, "Zone totals differ"
    assert borough_pickups["total_pickups"].sum() == all_pickups, "Borough/category totals differ"
    assert abs(borough_pickups["pickup_share_pct"].sum() - 100) < 1e-8, "Shares do not sum to 100%"
    display(borough_pickups.round({"pickup_share_pct": 2}))
    display(zone_pickups[["PULocationID", "zone_label", "borough_category", "total_pickups", "pickup_share_pct"]]
            .head(15).round({"pickup_share_pct": 2}))

    fig, axes = plt.subplots(1, 2, figsize=(15, 7), gridspec_kw={"width_ratios": [1, 1.5]})
    axes[0].barh(borough_pickups["borough_category"], borough_pickups["total_pickups"] / 1e6, color="#24689b")
    axes[0].invert_yaxis()
    axes[0].set(title="Borough or special category (all zones)", xlabel="Recorded pickups (millions)")
    for position, row in enumerate(borough_pickups.itertuples()):
        axes[0].text(row.total_pickups / 1e6 + 0.5, position, f"{row.pickup_share_pct:.2f}%", va="center", fontsize=9)
    axes[0].set_xlim(0, borough_pickups.total_pickups.max() / 1e6 * 1.22)
    top_zones = zone_pickups.head(15).copy()
    labels = top_zones["zone_label"] + " [" + top_zones["PULocationID"].astype(str) + "]"
    axes[1].barh(labels, top_zones["total_pickups"] / 1e6, color="#ad4b16")
    axes[1].invert_yaxis()
    axes[1].set(title="Top 15 pickup zones (LocationID in brackets)", xlabel="Recorded pickups (millions)")
    fig.suptitle("NYC Yellow Taxi pickup geography, 2023–2025")
    fig.text(0.5, 0.015, "Pickup location totals; percentages use all eligible pickups. Special categories retained; no area/population adjustment.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 0.95))
    zone_pickups.to_csv(ROOT / "outputs" / "tables" / "zone_pickup_totals.csv", index=False)
    borough_pickups.to_csv(ROOT / "outputs" / "tables" / "borough_pickup_totals.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "pickup_geography.png", dpi=300)
    _finish_figure(fig, show)
    return zone_pickups, borough_pickups

def analyze_travel_distributions(con, ROOT, trip_check, *, display=_display_table, show=False):
    """Step 7: Travel-eligible duration, distance, and speed distributions."""
    travel_metrics = [
        ("trip_duration_minutes", "Duration (minutes)"),
        ("trip_distance", "Recorded distance (miles)"),
        ("average_trip_speed_mph", "Derived average speed (mph)")
    ]
    summary_rows = []
    travel_histograms = {}
    for column, label in travel_metrics:
        # Column names are fixed above, not supplied by external input.
        result = con.sql(f"""
            SELECT count(*) AS eligible_trips,
                   count(*) FILTER (WHERE {column} IS NULL) AS missing,
                   count(*) FILTER (WHERE {column} IS NOT NULL AND NOT isfinite({column})) AS nonfinite,
                   count(*) FILTER (WHERE {column} <= 0) AS nonpositive,
                   min({column}) AS minimum, avg({column}) AS mean,
                   approx_quantile({column}, [0.5, 0.9, 0.95, 0.99, 0.999]) AS percentiles,
                   max({column}) AS maximum
            FROM trip_features WHERE is_travel_eligible
        """).df().iloc[0]
        assert result.eligible_trips == trip_check.loc[0, "travel_eligible"], "Eligible count differs"
        assert result.missing == 0 and result.nonfinite == 0 and result.nonpositive == 0, (
            f"Investigate invalid {column} before logarithmic plotting")
        p50, p90, p95, p99, p999 = result.percentiles
        summary_rows.append(dict(metric=column, eligible_trips=int(result.eligible_trips),
            missing=int(result.missing), nonfinite=int(result.nonfinite), nonpositive=int(result.nonpositive),
            minimum=result.minimum, mean=result["mean"], approximate_p50=p50,
            approximate_p90=p90, approximate_p95=p95, approximate_p99=p99,
            approximate_p999=p999, maximum=result.maximum))
        bins = con.sql(f"""
            SELECT CAST(floor(log10({column}) * 10) AS INTEGER) AS log_bin,
                   count(*) AS trips
            FROM trip_features WHERE is_travel_eligible
            GROUP BY log_bin ORDER BY log_bin
        """).df()
        assert bins["trips"].sum() == result.eligible_trips, "Histogram omitted trips"
        # Include empty bins explicitly so gaps in the tails are visible.
        bins = bins.set_index("log_bin").reindex(
            range(int(bins.log_bin.min()), int(bins.log_bin.max()) + 1), fill_value=0).reset_index()
        bins["lower_edge"] = 10.0 ** (bins["log_bin"] / 10)
        bins["upper_edge"] = 10.0 ** ((bins["log_bin"] + 1) / 10)
        travel_histograms[column] = bins
    travel_summary = pd.DataFrame(summary_rows)
    display(travel_summary.round(3))

    fig, axes = plt.subplots(1, 3, figsize=(16, 5.5))
    for ax, (column, label) in zip(axes, travel_metrics):
        bins = travel_histograms[column]
        ax.bar(bins["lower_edge"], bins["trips"], width=bins["upper_edge"] - bins["lower_edge"],
               align="edge", color="#24689b", linewidth=0)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set(xlabel=label, ylabel="Trips per logarithmic bin (log scale)")
        median = travel_summary.loc[travel_summary.metric.eq(column), "approximate_p50"].iloc[0]
        ax.axvline(median, color="#ad4b16", linestyle="--", label=f"Approx. median: {median:,.2f}")
        ax.legend(fontsize=8)
    fig.suptitle("NYC Yellow Taxi travel-eligible trips: full distributions, 2023–2025")
    fig.text(0.5, 0.015, "All 124,713,271 eligible trips included; both axes logarithmic. Zero-count bins have no visible bar.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 0.95))
    travel_summary.to_csv(ROOT / "outputs" / "tables" / "travel_distribution_summary.csv", index=False)
    for column, bins in travel_histograms.items():
        bins.to_csv(ROOT / "outputs" / "tables" / f"{column}_histogram.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "travel_distributions.png", dpi=300)
    _finish_figure(fig, show)
    return travel_metrics, travel_summary, travel_histograms

def diagnose_extremes(con, ROOT, trip_check, travel_metrics, *, display=_display_table, show=False):
    """Step 8: Investigate extreme records without excluding them."""
    diagnostic_criteria = {
        "duration_below_1_min": "trip_duration_minutes < 1",
        "duration_above_120_min": "trip_duration_minutes > 120",
        "duration_above_1440_min": "trip_duration_minutes > 1440",
        "distance_above_100_miles": "trip_distance > 100",
        "speed_above_80_mph": "average_trip_speed_mph > 80",
        "speed_above_100_mph": "average_trip_speed_mph > 100"
    }
    union_condition = " OR ".join(f"({condition})" for condition in diagnostic_criteria.values())
    count_expressions = [f"count(*) FILTER (WHERE {condition}) AS {name}"
                         for name, condition in diagnostic_criteria.items()]
    count_expressions.append(f"count(*) FILTER (WHERE {union_condition}) AS any_diagnostic")
    counts = con.sql("SELECT count(*) AS eligible_trips, " + ", ".join(count_expressions)
                     + " FROM trip_features WHERE is_travel_eligible").df().iloc[0]
    assert counts.eligible_trips == trip_check.loc[0, "travel_eligible"], "Eligible denominator changed"
    diagnostic_counts = pd.DataFrame([
        {"criterion": name, "condition": condition, "trips": int(counts[name]),
         "share_of_eligible_pct": 100 * counts[name] / counts.eligible_trips}
        for name, condition in list(diagnostic_criteria.items()) + [("any_diagnostic", union_condition)]
    ])
    assert diagnostic_counts["trips"].between(0, counts.eligible_trips).all()
    assert counts.any_diagnostic >= max(counts[name] for name in diagnostic_criteria)
    assert counts.any_diagnostic <= sum(counts[name] for name in diagnostic_criteria)
    display(diagnostic_counts.round({"share_of_eligible_pct": 4}))

    extreme_examples = []
    for metric, label in travel_metrics:
        examples = con.sql(f"""
            SELECT '{metric}' AS ranked_by, tpep_pickup_datetime, tpep_dropoff_datetime,
                   PULocationID, DOLocationID, trip_distance, trip_duration_minutes,
                   average_trip_speed_mph, source_file
            FROM trip_features WHERE is_travel_eligible
            ORDER BY {metric} DESC, tpep_pickup_datetime, tpep_dropoff_datetime,
                     PULocationID, DOLocationID, trip_distance, trip_duration_minutes, source_file
            LIMIT 5
        """).df()
        extreme_examples.append(examples)
        print(f"Largest five values: {label}")
        display(examples)
    extreme_examples = pd.concat(extreme_examples, ignore_index=True)
    assert len(extreme_examples) == 15, "Expected five examples per metric"
    diagnostic_counts.to_csv(ROOT / "outputs" / "tables" / "travel_outlier_diagnostics.csv", index=False)
    extreme_examples.to_csv(ROOT / "outputs" / "tables" / "travel_extreme_examples.csv", index=False)
    return counts, diagnostic_counts, extreme_examples

def analyze_sensitivity(con, ROOT, trip_check, travel_metrics, counts, *, display=_display_table, show=False):
    """Step 9: Sensitivity to candidate travel restrictions."""
    sensitivity_scenarios = {
        "Original eligible": "TRUE",
        "Broad upper limits": ("trip_duration_minutes <= 1440 AND trip_distance <= 100 "
                               "AND average_trip_speed_mph <= 100"),
        "Narrower limits": ("trip_duration_minutes BETWEEN 1 AND 120 AND trip_distance <= 100 "
                            "AND average_trip_speed_mph <= 80")
    }
    metric_expressions = []
    for column, label in travel_metrics:
        metric_expressions.extend([
            f"avg({column}) AS {column}_mean",
            f"approx_quantile({column}, [0.5, 0.9, 0.99]) AS {column}_quantiles"
        ])
    scenario_counts = []
    summary_records = []
    for scenario, condition in sensitivity_scenarios.items():
        row = con.sql("SELECT count(*) AS retained_trips, " + ", ".join(metric_expressions)
                      + " FROM trip_features WHERE is_travel_eligible AND (" + condition + ")").df().iloc[0]
        retained = int(row.retained_trips)
        assert 0 < retained <= int(trip_check.loc[0, "travel_eligible"]), "Invalid retained count"
        removed = int(trip_check.loc[0, "travel_eligible"]) - retained
        scenario_counts.append(dict(scenario=scenario, condition=condition, retained_trips=retained,
                                   removed_trips=removed,
                                   removed_pct=100 * removed / int(trip_check.loc[0, "travel_eligible"])))
        for column, label in travel_metrics:
            median, p90, p99 = row[f"{column}_quantiles"]
            summary_records.append(dict(scenario=scenario, metric=column,
                                        mean=row[f"{column}_mean"], approximate_median=median,
                                        approximate_p90=p90, approximate_p99=p99))
    sensitivity_counts = pd.DataFrame(scenario_counts)
    sensitivity_summary = pd.DataFrame(summary_records)
    retained_counts = sensitivity_counts.set_index("scenario")["retained_trips"]
    assert retained_counts["Original eligible"] == int(trip_check.loc[0, "travel_eligible"])
    assert retained_counts["Original eligible"] >= retained_counts["Broad upper limits"] >= retained_counts["Narrower limits"]
    # The narrower candidate is precisely the complement of Step 8's diagnostic union.
    assert sensitivity_counts.set_index("scenario").loc["Narrower limits", "removed_trips"] == int(counts.any_diagnostic)
    assert (sensitivity_counts["retained_trips"] + sensitivity_counts["removed_trips"]).eq(
        int(trip_check.loc[0, "travel_eligible"])).all()
    print("Retained and removed trips (candidate conditions are documented above):")
    display(sensitivity_counts.drop(columns="condition").round({"removed_pct": 4}))
    for column, label in travel_metrics:
        print(label)
        display(sensitivity_summary.loc[sensitivity_summary.metric.eq(column)]
                .drop(columns="metric").reset_index(drop=True).round(3))
    sensitivity_counts.to_csv(ROOT / "outputs" / "tables" / "travel_sensitivity_counts.csv", index=False)
    sensitivity_summary.to_csv(ROOT / "outputs" / "tables" / "travel_sensitivity_summary.csv", index=False)
    return sensitivity_counts, sensitivity_summary

def analyze_distance_duration(con, ROOT, trip_check, *, display=_display_table, show=False):
    """Step 10: Distance–duration relationship."""
    distance_duration_bins = con.sql("""
    SELECT CAST(floor(log10(trip_distance) * 5) AS INTEGER) AS distance_bin,
           CAST(floor(log10(trip_duration_minutes) * 5) AS INTEGER) AS duration_bin,
           count(*) AS trips
    FROM trip_features WHERE is_travel_eligible
    GROUP BY distance_bin, duration_bin
    ORDER BY distance_bin, duration_bin
    """).df()
    assert distance_duration_bins["trips"].sum() == int(trip_check.loc[0, "travel_eligible"]), "2D histogram omitted trips"

    distance_duration_bands = con.sql("""
    WITH banded AS (
        SELECT trip_duration_minutes,
               CASE WHEN trip_distance <= 1 THEN 0 WHEN trip_distance <= 2 THEN 1
                    WHEN trip_distance <= 5 THEN 2 WHEN trip_distance <= 10 THEN 3
                    WHEN trip_distance <= 20 THEN 4 WHEN trip_distance <= 50 THEN 5
                    WHEN trip_distance <= 100 THEN 6 ELSE 7 END AS band_order
        FROM trip_features WHERE is_travel_eligible
    )
    SELECT band_order, count(*) AS trips,
           approx_quantile(trip_duration_minutes, [0.5, 0.9, 0.99]) AS duration_quantiles
    FROM banded GROUP BY band_order ORDER BY band_order
    """).df()
    band_labels = ["(0, 1]", "(1, 2]", "(2, 5]", "(5, 10]", "(10, 20]", "(20, 50]", "(50, 100]", "Above 100"]
    distance_duration_bands["distance_band_miles"] = distance_duration_bands["band_order"].map(dict(enumerate(band_labels)))
    for index, label in enumerate(["approximate_median_minutes", "approximate_p90_minutes", "approximate_p99_minutes"]):
        distance_duration_bands[label] = distance_duration_bands["duration_quantiles"].map(lambda values: values[index])
    distance_duration_bands = distance_duration_bands.drop(columns="duration_quantiles")
    assert distance_duration_bands["band_order"].tolist() == list(range(8)), "Missing distance band"
    assert distance_duration_bands["trips"].sum() == int(trip_check.loc[0, "travel_eligible"]), "Distance bands omitted trips"
    display(distance_duration_bands.drop(columns="band_order").round(2))

    import numpy as np
    from matplotlib.colors import LogNorm
    x_bins = range(int(distance_duration_bins.distance_bin.min()), int(distance_duration_bins.distance_bin.max()) + 1)
    y_bins = range(int(distance_duration_bins.duration_bin.min()), int(distance_duration_bins.duration_bin.max()) + 1)
    grid = distance_duration_bins.pivot(index="duration_bin", columns="distance_bin", values="trips").reindex(
        index=y_bins, columns=x_bins).fillna(0)
    x_edges = 10.0 ** (np.arange(x_bins.start, x_bins.stop + 1) / 5)
    y_edges = 10.0 ** (np.arange(y_bins.start, y_bins.stop + 1) / 5)
    fig, ax = plt.subplots(figsize=(11, 6))
    mesh = ax.pcolormesh(x_edges, y_edges, np.ma.masked_equal(grid.to_numpy(), 0),
                         norm=LogNorm(vmin=1, vmax=grid.to_numpy().max()), cmap="YlOrRd", shading="flat")
    fig.colorbar(mesh, ax=ax, label="Trips per distance–duration bin (log color scale)")
    # At 60 mph, the numerical duration in minutes equals the distance in miles.
    line_start = max(x_edges[0], y_edges[0])
    line_end = min(x_edges[-1], y_edges[-1])
    ax.plot([line_start, line_end], [line_start, line_end], linestyle="--", color="#24689b",
            linewidth=1.2, label="60 mph arithmetic reference (not a filter)")
    ax.set(xscale="log", yscale="log", xlim=(x_edges[0], x_edges[-1]), ylim=(y_edges[0], y_edges[-1]),
           xlabel="Recorded distance (miles; log scale)", ylabel="Recorded duration (minutes; log scale)",
           title="NYC Yellow Taxi distance and duration, 2023–2025")
    ax.legend(loc="upper left", fontsize=8)
    fig.text(0.5, 0.015, "All 124,713,271 travel-eligible trips; no additional restrictions. Blank cells contain zero trips.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    (ROOT / "outputs" / "tables").mkdir(parents=True, exist_ok=True)
    (ROOT / "outputs" / "figures").mkdir(parents=True, exist_ok=True)
    distance_duration_bins.to_csv(ROOT / "outputs" / "tables" / "distance_duration_bins.csv", index=False)
    distance_duration_bands.to_csv(ROOT / "outputs" / "tables" / "distance_duration_bands.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "distance_duration_relationship.png", dpi=300)
    _finish_figure(fig, show)
    return distance_duration_bins, distance_duration_bands, band_labels

def analyze_pickup_periods(con, ROOT, trip_check, band_labels, distance_duration_bands, *, display=_display_table, show=False):
    """Step 11: Weekday peak/off-peak duration within distance bands."""
    period_band_summary = con.sql("""
    WITH grouped AS (
        SELECT trip_distance, trip_duration_minutes,
               CASE WHEN is_weekend THEN 'Weekend (accounting only)'
                    WHEN hour_of_day >= 7 AND hour_of_day < 10 THEN 'AM window (07–10)'
                    WHEN hour_of_day >= 16 AND hour_of_day < 19 THEN 'PM window (16–19)'
                    ELSE 'Other weekday hours' END AS period,
               CASE WHEN trip_distance <= 1 THEN 0 WHEN trip_distance <= 2 THEN 1
                    WHEN trip_distance <= 5 THEN 2 WHEN trip_distance <= 10 THEN 3
                    WHEN trip_distance <= 20 THEN 4 WHEN trip_distance <= 50 THEN 5
                    WHEN trip_distance <= 100 THEN 6 ELSE 7 END AS band_order
        FROM trip_features WHERE is_travel_eligible
    )
    SELECT period, band_order, count(*) AS trips,
           avg(trip_distance) AS mean_distance_miles,
           avg(trip_duration_minutes) AS mean_duration_minutes,
           approx_quantile(trip_duration_minutes, [0.5, 0.9]) AS duration_quantiles
    FROM grouped
    GROUP BY period, band_order
    ORDER BY period, band_order
    """).df()
    period_band_summary["distance_band_miles"] = period_band_summary["band_order"].map(dict(enumerate(band_labels)))
    period_band_summary["approximate_median_minutes"] = period_band_summary["duration_quantiles"].map(lambda values: values[0])
    period_band_summary["approximate_p90_minutes"] = period_band_summary["duration_quantiles"].map(lambda values: values[1])
    period_band_summary = period_band_summary.drop(columns="duration_quantiles")
    assert period_band_summary["trips"].sum() == int(trip_check.loc[0, "travel_eligible"]), "Period accounting omitted trips"
    assert not period_band_summary.duplicated(["period", "band_order"]).any(), "Duplicate period-band keys"
    # All periods together must recover every distance-band count from Step 10.
    recombined_bands = period_band_summary.groupby("band_order")["trips"].sum()
    previous_bands = distance_duration_bands.set_index("band_order")["trips"]
    assert recombined_bands.equals(previous_bands), "Distance-band counts differ"
    period_counts = period_band_summary.groupby("period", as_index=False)["trips"].sum()
    print("Population accounting (all eligible trips; weekends are separate):")
    display(period_counts)
    weekday_periods = ["AM window (07–10)", "PM window (16–19)", "Other weekday hours"]
    weekday_comparison = period_band_summary.loc[period_band_summary.period.isin(weekday_periods)].copy()
    for period in weekday_periods:
        group = weekday_comparison.loc[weekday_comparison.period.eq(period)].sort_values("band_order")
        assert group["band_order"].tolist() == list(range(8)), "Missing distance band within period"
        print(period)
        display(group.drop(columns=["period", "band_order"]).reset_index(drop=True).round(2))

    fig, ax = plt.subplots(figsize=(12, 6))
    for period, color, marker, offset in zip(weekday_periods, ["#24689b", "#ad4b16", "#26734d"],
                                             ["o", "s", "^"], [-0.18, 0, 0.18]):
        group = weekday_comparison.loc[weekday_comparison.period.eq(period)].sort_values("band_order")
        ax.scatter(group["band_order"] + offset, group["approximate_median_minutes"],
                   marker=marker, color=color, label=period, s=45)
    ax.set(xticks=range(8), xticklabels=band_labels, xlabel="Recorded distance band (miles; categorical spacing)",
           ylabel="Approximate median recorded duration (minutes)",
           title="NYC Yellow Taxi weekday duration by distance and pickup period, 2023–2025")
    ax.set_ylim(bottom=0)
    ax.axvspan(6.5, 7.5, color="gray", alpha=0.1)
    ax.legend(title="Exploratory clock windows", fontsize=9)
    fig.text(0.5, 0.015, "Original travel-eligible baseline; no candidate restrictions. Shaded >100-mile band includes known anomalies; no route matching.",
             ha="center", fontsize=9)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    period_band_summary.to_csv(ROOT / "outputs" / "tables" / "pickup_period_distance_duration.csv", index=False)
    period_counts.to_csv(ROOT / "outputs" / "tables" / "pickup_period_population_counts.csv", index=False)
    fig.savefig(ROOT / "outputs" / "figures" / "weekday_period_duration_by_distance.png", dpi=300)
    _finish_figure(fig, show)
    return period_band_summary, period_counts, weekday_comparison

def run_eda(root, *, display=_display_table, show=False):
    """Run all analyses in notebook order, returning main summaries."""
    ROOT = Path(root).resolve()
    con = None
    try:
        con = connect_data(ROOT, display=display, show=show)
        verification = verify_demand(con, display=display, show=show)
        trip_check = verify_trips(con, display=display, show=show)
        hourly = analyze_hourly(con, ROOT, verification, display=display, show=show)
        weekday_weekend = analyze_weekday_weekend(con, ROOT, hourly, display=display, show=show)
        day_hour = analyze_day_hour(con, ROOT, hourly, weekday_weekend, display=display, show=show)
        monthly = analyze_monthly(con, ROOT, verification, hourly, display=display, show=show)
        zone_pickups, borough_pickups = analyze_geography(con, ROOT, monthly, verification, display=display, show=show)
        travel_metrics, travel_summary, travel_histograms = analyze_travel_distributions(con, ROOT, trip_check, display=display, show=show)
        counts, diagnostic_counts, extreme_examples = diagnose_extremes(con, ROOT, trip_check, travel_metrics, display=display, show=show)
        sensitivity_counts, sensitivity_summary = analyze_sensitivity(con, ROOT, trip_check, travel_metrics, counts, display=display, show=show)
        distance_duration_bins, distance_duration_bands, band_labels = analyze_distance_duration(con, ROOT, trip_check, display=display, show=show)
        period_band_summary, period_counts, weekday_comparison = analyze_pickup_periods(con, ROOT, trip_check, band_labels, distance_duration_bands, display=display, show=show)
        return {"verification": verification, "trip_check": trip_check,
                "sensitivity_counts": sensitivity_counts, "period_counts": period_counts}
    finally:
        if con is not None:
            con.close()
