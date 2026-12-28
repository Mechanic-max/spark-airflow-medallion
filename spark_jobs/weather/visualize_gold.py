"""
Gold Layer Weather Analytics Visualizer (Python + Matplotlib)
-------------------------------------------------------------
Reads Gold Parquet tables produced by Scala Spark or PySpark and generates
4 publication-quality PNG charts answering key tourist & sightseeing questions:
  1. Cloudy / Poor-Sky vs Clear / Sunny observation share by city
  2. Visibility comparison (avg visibility km + % difficult-to-see <= 5 km)
  3. Tourist Comfort Ranking (0-100 score combining temp, visibility, skies & wind)
  4. Daily temperature & 7-day rolling trend across cities
"""

import argparse
import os
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # Non-interactive backend for headless Docker execution
import matplotlib.pyplot as plt
import pandas as pd


def plot_cloudy_vs_clear(tourist_df: pd.DataFrame, out_path: Path) -> None:
    df = tourist_df.sort_values("cloudy_obs_pct", ascending=False).reset_index(drop=True)
    cities = [f"{r.city}\n({r.country})" for r in df.itertuples()]
    x = range(len(cities))
    width = 0.38

    fig, ax = plt.subplots(figsize=(10, 5.5))
    bars_cloudy = ax.bar(
        [i - width / 2 for i in x],
        df["cloudy_obs_pct"],
        width=width,
        label="Cloudy / Overcast / Fog / Rain (%)",
        color="#64748b",
    )
    bars_clear = ax.bar(
        [i + width / 2 for i in x],
        df["clear_sunny_pct"],
        width=width,
        label="Clear / Sunny / Fair (%)",
        color="#f59e0b",
    )

    for bars in (bars_cloudy, bars_clear):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 4),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=9,
                fontweight="bold",
            )

    ax.set_title("Cloudy vs Clear Sky Observations by City (Sightseeing Suitability)", fontsize=13, fontweight="bold", pad=12)
    ax.set_ylabel("Percentage of Observations (%)")
    ax.set_xticks(list(x))
    ax.set_xticklabels(cities)
    ax.set_ylim(0, max(105, df[["cloudy_obs_pct", "clear_sunny_pct"]].max().max() + 12))
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_visibility_difficulty(tourist_df: pd.DataFrame, out_path: Path) -> None:
    df = tourist_df.sort_values("low_visibility_pct", ascending=False).reset_index(drop=True)
    cities = [f"{r.city}\n({r.country})" for r in df.itertuples()]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.2))

    # Left panel: % Difficult to See (<= 5 km)
    colors_low = ["#dc2626" if v >= 30 else "#f97316" if v >= 10 else "#16a34a" for v in df["low_visibility_pct"]]
    b1 = ax1.bar(cities, df["low_visibility_pct"], color=colors_low)
    for bar in b1:
        h = bar.get_height()
        ax1.annotate(f"{h:.1f}%", (bar.get_x() + bar.get_width() / 2, h), xytext=(0, 4), textcoords="offset points", ha="center", fontweight="bold", fontsize=9)
    ax1.set_title("Difficult-to-See Weather (Visibility <= 5 km)", fontsize=12, fontweight="bold")
    ax1.set_ylabel("% of Observations with Low Visibility")
    ax1.set_ylim(0, max(105, df["low_visibility_pct"].max() + 12))
    ax1.grid(axis="y", linestyle="--", alpha=0.4)

    # Right panel: Average Visibility (km)
    b2 = ax2.bar(cities, df["avg_visibility_km"].fillna(0), color="#0284c7")
    for bar in b2:
        h = bar.get_height()
        ax2.annotate(f"{h:.1f} km", (bar.get_x() + bar.get_width() / 2, h), xytext=(0, 4), textcoords="offset points", ha="center", fontweight="bold", fontsize=9)
    ax2.set_title("Average Visibility Distance by City", fontsize=12, fontweight="bold")
    ax2.set_ylabel("Average Visibility (km)")
    ax2.set_ylim(0, max(20, (df["avg_visibility_km"].fillna(0).max() or 10) * 1.25))
    ax2.grid(axis="y", linestyle="--", alpha=0.4)

    fig.suptitle("Where Is It Hardest vs Easiest to See?", fontsize=14, fontweight="bold", y=1.01)
    plt.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def plot_tourist_comfort_ranking(tourist_df: pd.DataFrame, out_path: Path) -> None:
    df = tourist_df.sort_values("tourist_comfort_score", ascending=True).reset_index(drop=True)
    labels = [
        f"#{int(r.tourist_rank)} {r.city} ({r.country})\nAvg Temp: {r.avg_temp_c:.1f}°C | Vis: {r.avg_visibility_km or 0:.1f} km"
        for r in df.itertuples()
    ]
    scores = df["tourist_comfort_score"]
    colors = ["#10b981" if s >= 65 else "#3b82f6" if s >= 45 else "#94a3b8" for s in scores]

    fig, ax = plt.subplots(figsize=(10.5, 5.5))
    bars = ax.barh(labels, scores, color=colors, height=0.55)
    for bar in bars:
        w = bar.get_width()
        ax.annotate(
            f"{w:.1f} / 100",
            xy=(w, bar.get_y() + bar.get_height() / 2),
            xytext=(6, 0),
            textcoords="offset points",
            va="center",
            ha="left",
            fontsize=10,
            fontweight="bold",
        )

    ax.set_title(
        "Easiest City for Tourists to Visit (Tourist Comfort Score: Temp + Visibility + Clear Skies + Wind)",
        fontsize=12,
        fontweight="bold",
        pad=12,
    )
    ax.set_xlabel("Tourist Comfort Score (0 = Harsh, 100 = Ideal ~20°C, Clear & High Visibility)")
    ax.set_xlim(0, 112)
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_daily_temp_trends(daily_df: pd.DataFrame, out_path: Path) -> None:
    df = daily_df.copy()
    df["obs_date"] = pd.to_datetime(df["obs_date"])
    df = df.sort_values(["city", "obs_date"])

    fig, ax = plt.subplots(figsize=(11, 5.5))
    for (country, city), grp in df.groupby(["country", "city"]):
        ax.plot(
            grp["obs_date"],
            grp["avg_temp_c"],
            marker="o",
            linewidth=2,
            label=f"{city} ({country}) — Avg: {grp['avg_temp_c'].mean():.1f}°C",
        )

    ax.axhline(20, color="#16a34a", linestyle="--", alpha=0.5, label="Ideal Tourist Temp (20°C)")
    ax.axhline(0, color="#2563eb", linestyle=":", alpha=0.5, label="Freezing (0°C)")
    ax.set_title("Daily Average Temperature Comparison Across Cities", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Date")
    ax.set_ylabel("Temperature (°C)")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(loc="best", fontsize=9)
    fig.autofmt_xdate()
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate PNG charts from Weather Gold Parquet tables.")
    parser.add_argument(
        "--gold-dir",
        default=os.environ.get("GOLD_DIR", "/opt/airflow/data/gold/weather"),
        help="Directory containing Gold Parquet tables.",
    )
    parser.add_argument(
        "--charts-dir",
        default=os.environ.get("CHARTS_DIR", "/opt/airflow/data/gold/weather_charts"),
        help="Output directory for PNG charts.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    gold_dir = Path(args.gold_dir)
    charts_dir = Path(args.charts_dir)
    charts_dir.mkdir(parents=True, exist_ok=True)

    tourist_df = pd.read_parquet(gold_dir / "tourist_suitability_summary")
    daily_df = pd.read_parquet(gold_dir / "daily_city_summary")

    if tourist_df.empty or daily_df.empty:
        print("Gold tables are empty — cannot generate charts.", file=sys.stderr)
        return 1

    plot_cloudy_vs_clear(tourist_df, charts_dir / "1_cloudy_vs_clear_by_city.png")
    plot_visibility_difficulty(tourist_df, charts_dir / "2_visibility_difficulty_by_city.png")
    plot_tourist_comfort_ranking(tourist_df, charts_dir / "3_tourist_comfort_ranking.png")
    plot_daily_temp_trends(daily_df, charts_dir / "4_daily_temp_trends.png")

    print(f"Generated 4 Gold analytics charts in {charts_dir}:")
    for p in sorted(charts_dir.glob("*.png")):
        print(f"  - {p.name} ({p.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
