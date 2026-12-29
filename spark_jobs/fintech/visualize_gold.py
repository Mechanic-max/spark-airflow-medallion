"""
FinTech Gold Layer Financial Visualizer (Python + Matplotlib)
-------------------------------------------------------------
Reads FinTech Gold Parquet tables (Scala or PySpark) and generates 4 clean
financial PNG charts:
  1. Indexed Price Performance (Base = 100) across all tracked assets
  2. Risk-Reward Ranking (Total Return %, Volatility %, Max Drawdown %)
  3. Detected Market Anomalies (Price Surges, Price Crashes, Volume Spikes)
  4. Hourly Liquidity Profile (Average USD Volume across UTC hours 0-23)
"""

import argparse
import os
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # Headless backend for Docker
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


def plot_normalized_performance(daily_df: pd.DataFrame, out_path: Path) -> None:
    df = daily_df.copy()
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df = df.sort_values(["symbol", "trade_date"])

    fig, ax = plt.subplots(figsize=(11, 5.5))
    for symbol, grp in df.groupby("symbol"):
        first_close = grp["daily_close"].iloc[0]
        if first_close and first_close > 0:
            indexed = (grp["daily_close"] / first_close) * 100.0
            final_ret = indexed.iloc[-1] - 100.0
            ax.plot(
                grp["trade_date"],
                indexed,
                marker="o",
                linewidth=2,
                label=f"{symbol} ({final_ret:+.2f}%)",
            )

    ax.axhline(100.0, color="#64748b", linestyle="--", alpha=0.6, label="Start Baseline (100)")
    ax.set_title("Normalized Asset Performance Comparison (Indexed: Day 1 = 100)", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Trade Date (UTC)")
    ax.set_ylabel("Indexed Price (Base = 100)")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(loc="best", fontsize=9)
    fig.autofmt_xdate()
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_risk_reward_ranking(risk_df: pd.DataFrame, out_path: Path) -> None:
    df = risk_df.sort_values("risk_adjusted_score", ascending=True).reset_index(drop=True)
    labels = [
        f"#{int(r.performance_rank)} {r.symbol}\nVol: {r.hourly_volatility_pct:.2f}% | Max DD: {r.max_drawdown_pct:.1f}%"
        for r in df.itertuples()
    ]
    returns = df["total_return_pct"]
    colors = ["#10b981" if v >= 0 else "#ef4444" for v in returns]

    fig, ax = plt.subplots(figsize=(10.5, 5.5))
    bars = ax.barh(labels, returns, color=colors, height=0.55)
    ax.axvline(0, color="#334155", linewidth=1)

    for bar, row in zip(bars, df.itertuples()):
        w = bar.get_width()
        offset = 6 if w >= 0 else -6
        ha = "left" if w >= 0 else "right"
        ax.annotate(
            f"{w:+.2f}% (Score: {row.risk_adjusted_score:.1f})",
            xy=(w, bar.get_y() + bar.get_height() / 2),
            xytext=(offset, 0),
            textcoords="offset points",
            va="center",
            ha=ha,
            fontsize=9,
            fontweight="bold",
        )

    pad = max(3.0, returns.abs().max() * 0.45)
    ax.set_xlim(min(0, returns.min()) - pad, max(0, returns.max()) + pad)
    ax.set_title("Asset Risk-Reward Ranking (Total Return %, Volatility & Max Drawdown)", fontsize=12, fontweight="bold", pad=12)
    ax.set_xlabel("Period Total Return (%)")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_market_anomalies(anomalies_df: pd.DataFrame, all_symbols: list[str], out_path: Path) -> None:
    anomaly_types = ["PRICE_SURGE", "PRICE_CRASH", "VOLUME_SPIKE"]
    palette = {
        "PRICE_SURGE": "#16a34a",
        "PRICE_CRASH": "#dc2626",
        "VOLUME_SPIKE": "#f59e0b",
    }

    if anomalies_df.empty:
        counts = pd.DataFrame(0, index=all_symbols, columns=anomaly_types)
    else:
        counts = (
            anomalies_df.groupby(["symbol", "anomaly_type"])
            .size()
            .unstack(fill_value=0)
            .reindex(index=all_symbols, columns=anomaly_types, fill_value=0)
        )

    fig, ax = plt.subplots(figsize=(10, 5.2))
    bottom = pd.Series(0, index=counts.index)
    for atype in anomaly_types:
        vals = counts[atype]
        ax.bar(counts.index, vals, bottom=bottom, label=atype.replace("_", " ").title(), color=palette[atype])
        bottom = bottom + vals

    for i, total in enumerate(bottom):
        ax.annotate(
            f"{int(total)}",
            xy=(i, total),
            xytext=(0, 4),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=9,
            fontweight="bold",
        )

    ax.set_title("24-Hour Rolling Z-Score Market Anomalies Detected by Asset", fontsize=13, fontweight="bold", pad=12)
    ax.set_ylabel("Number of Hourly Anomalies Flagged")
    ax.set_ylim(0, max(5, bottom.max() * 1.25))
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_hourly_liquidity(liquidity_df: pd.DataFrame, out_path: Path) -> None:
    hourly_total = (
        liquidity_df.groupby("trade_hour_utc", as_index=False)["avg_hourly_volume_million_usd"]
        .sum()
        .sort_values("trade_hour_utc")
    )

    fig, ax = plt.subplots(figsize=(11, 5))
    bars = ax.bar(
        hourly_total["trade_hour_utc"],
        hourly_total["avg_hourly_volume_million_usd"],
        color="#0284c7",
        alpha=0.88,
    )
    peak_idx = hourly_total["avg_hourly_volume_million_usd"].idxmax()
    peak_hour = int(hourly_total.loc[peak_idx, "trade_hour_utc"])
    peak_vol = hourly_total.loc[peak_idx, "avg_hourly_volume_million_usd"]
    bars[list(hourly_total.index).index(peak_idx)].set_color("#f59e0b")

    ax.annotate(
        f"Peak: {peak_hour:02d}:00 UTC\n(${peak_vol:,.1f}M/hr)",
        xy=(peak_hour, peak_vol),
        xytext=(0, 8),
        textcoords="offset points",
        ha="center",
        fontsize=9,
        fontweight="bold",
        color="#b45309",
    )

    ax.set_title("Combined Hourly Trading Liquidity Profile Across All Assets (UTC)", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Hour of Day (UTC)")
    ax.set_ylabel("Average Combined Volume ($ Millions USD)")
    ax.set_xticks(range(0, 24))
    ax.set_ylim(0, peak_vol * 1.25 if peak_vol > 0 else 10)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    plt.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def plot_bullish_bearish_outlook(
    daily_df: pd.DataFrame,
    signals_df: pd.DataFrame,
    out_path: Path,
) -> None:
    """
    2-panel Bullish/Bearish Outlook & 3-Day Linear Trend Projection chart
    based on the past 10+ days of daily closes, with an automated callout note
    highlighting the most promising coin vs declining coins.
    """
    df = daily_df.copy()
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df = df.sort_values(["symbol", "trade_date"])

    sig = signals_df.sort_values("promising_rank").reset_index(drop=True)
    sig_map = {r.symbol: r for r in sig.itertuples()}

    fig, (ax_top, ax_bot) = plt.subplots(
        2, 1, figsize=(12.5, 9.5), gridspec_kw={"height_ratios": [1.35, 1.0]}
    )

    signal_colors = {
        "BULLISH": "#16a34a",
        "BEARISH": "#dc2626",
        "NEUTRAL": "#f59e0b",
    }

    # --- Top Panel: Past 10+ Days Indexed Price + 3-Day Linear Trend Projection ---
    for symbol, grp in df.groupby("symbol"):
        recent = grp.tail(max(10, len(grp))).reset_index(drop=True)
        if len(recent) < 2 or recent["daily_close"].iloc[0] <= 0:
            continue

        base = recent["daily_close"].iloc[0]
        indexed = (recent["daily_close"] / base) * 100.0
        dates = recent["trade_date"]

        srow = sig_map.get(symbol)
        signal = srow.trend_signal if srow else "NEUTRAL"
        arrow = "▲" if signal == "BULLISH" else "▼" if signal == "BEARISH" else "●"
        color = signal_colors.get(signal, "#3b82f6")

        line = ax_top.plot(
            dates,
            indexed,
            marker="o",
            linewidth=2.2,
            label=f"{symbol} [{signal} {arrow}] 7d: {srow.return_7d_pct:+.2f}% | 10d: {srow.return_10d_pct:+.2f}%",
        )[0]
        line_color = line.get_color()

        # Simple linear regression on the last 10 days -> dashed 3-day projection
        fit_slice = indexed.tail(min(10, len(indexed))).values
        x_hist = np.arange(len(fit_slice), dtype=float)
        slope, intercept = np.polyfit(x_hist, fit_slice, 1)
        x_future = np.arange(len(fit_slice) - 1, len(fit_slice) + 3, dtype=float)
        y_future = intercept + slope * x_future
        last_date = dates.iloc[-1]
        future_dates = [last_date + pd.Timedelta(days=i) for i in range(4)]

        ax_top.plot(
            future_dates,
            y_future,
            linestyle="--",
            linewidth=1.8,
            alpha=0.8,
            color=line_color,
        )
        ax_top.scatter(future_dates[-1], y_future[-1], color=color, s=45, zorder=5)

    ax_top.axhline(100.0, color="#64748b", linestyle=":", alpha=0.6)
    ax_top.set_title(
        "Past 10+ Days Trend & 3-Day Linear Projection (Solid = Actual, Dashed = Statistical Trend Projection)",
        fontsize=12.5,
        fontweight="bold",
        pad=10,
    )
    ax_top.set_ylabel("Indexed Price (Start = 100)")
    ax_top.grid(True, linestyle="--", alpha=0.35)
    ax_top.legend(loc="best", fontsize=8.5)

    # --- Bottom Panel: 7-Day vs 10-Day Momentum Comparison + Signal Tag ---
    y_pos = np.arange(len(sig))
    bar_h = 0.35
    ax_bot.barh(y_pos - bar_h / 2, sig["return_7d_pct"], height=bar_h, label="Past 7 Days Return (%)", color="#0284c7")
    ax_bot.barh(y_pos + bar_h / 2, sig["return_10d_pct"], height=bar_h, label="Past 10 Days Return (%)", color="#6366f1")
    ax_bot.axvline(0, color="#334155", linewidth=1)

    labels = [
        f"#{int(r.promising_rank)} {r.symbol}  ({r.trend_signal})"
        for r in sig.itertuples()
    ]
    ax_bot.set_yticks(y_pos)
    ax_bot.set_yticklabels(labels, fontweight="bold")
    ax_bot.invert_yaxis()

    for idx, r in enumerate(sig.itertuples()):
        max_x = max(r.return_7d_pct, r.return_10d_pct, 0)
        color = signal_colors.get(r.trend_signal, "#334155")
        ax_bot.annotate(
            f"MA3 vs MA7: {r.ma_crossover_pct:+.2f}% | Score: {r.momentum_score:+.2f}",
            xy=(max_x, idx),
            xytext=(8, 0),
            textcoords="offset points",
            va="center",
            fontsize=8.5,
            fontweight="bold",
            color=color,
        )

    all_vals = pd.concat([sig["return_7d_pct"], sig["return_10d_pct"]])
    pad_right = max(4.0, all_vals.abs().max() * 0.65)
    pad_left = max(2.0, all_vals.abs().max() * 0.25)
    ax_bot.set_xlim(min(0, all_vals.min()) - pad_left, max(0, all_vals.max()) + pad_right)
    ax_bot.set_xlabel("Price Change (%)")
    ax_bot.set_title("Bullish vs Bearish Momentum Scorecard (Past 7d & 10d Returns + MA Crossover)", fontsize=12, fontweight="bold")
    ax_bot.grid(axis="x", linestyle="--", alpha=0.4)
    ax_bot.legend(loc="lower right", fontsize=8.5)

    # --- Automated Callout Note based on the Past 10+ Days ---
    top_row = sig.iloc[0]
    bottom_row = sig.iloc[-1]
    bullish_coins = sig.loc[sig["trend_signal"] == "BULLISH", "symbol"].tolist()
    bearish_coins = sig.loc[sig["trend_signal"] == "BEARISH", "symbol"].tolist()
    days_n = int(top_row["days_analyzed"])

    bullish_txt = ", ".join(bullish_coins) if bullish_coins else "None currently"
    bearish_txt = ", ".join(bearish_coins) if bearish_coins else "None currently"

    note_text = (
        f"ANALYST NOTE (Based on past {days_n} days of hourly Binance candles):\n"
        f"• Most Promising Coin Right Now: {top_row['symbol']} "
        f"(7d: {top_row['return_7d_pct']:+.2f}%, 10d: {top_row['return_10d_pct']:+.2f}%, "
        f"MA3 vs MA7: {top_row['ma_crossover_pct']:+.2f}%, Signal: {top_row['trend_signal']})\n"
        f"• Bullish Coins: {bullish_txt}   |   Going Down (Bearish): {bearish_txt} "
        f"(Weakest: {bottom_row['symbol']} {bottom_row['return_7d_pct']:+.2f}% over 7d)\n"
        f"Disclaimer: Statistical trend extrapolation for portfolio analytics only — not financial advice."
    )

    fig.text(
        0.5,
        0.01,
        note_text,
        ha="center",
        va="bottom",
        fontsize=9.2,
        bbox=dict(boxstyle="round,pad=0.6", facecolor="#f8fafc", edgecolor="#94a3b8", linewidth=1.2),
    )

    plt.tight_layout(rect=[0, 0.11, 1, 1])
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate PNG charts from FinTech Gold Parquet tables.")
    parser.add_argument(
        "--gold-dir",
        default=os.environ.get("GOLD_DIR", "/opt/airflow/data/gold/fintech"),
        help="Directory containing FinTech Gold Parquet tables.",
    )
    parser.add_argument(
        "--charts-dir",
        default=os.environ.get("CHARTS_DIR", "/opt/airflow/data/gold/fintech_charts"),
        help="Output directory for PNG charts.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    gold_dir = Path(args.gold_dir)
    charts_dir = Path(args.charts_dir)
    charts_dir.mkdir(parents=True, exist_ok=True)

    daily_df = pd.read_parquet(gold_dir / "daily_market_summary")
    risk_df = pd.read_parquet(gold_dir / "risk_reward_ranking")
    anomalies_df = pd.read_parquet(gold_dir / "market_anomalies")
    liquidity_df = pd.read_parquet(gold_dir / "hourly_liquidity_profile")
    signals_df = pd.read_parquet(gold_dir / "market_trend_signals")

    if daily_df.empty or risk_df.empty:
        print("FinTech Gold tables are empty — cannot generate charts.", file=sys.stderr)
        return 1

    all_symbols = sorted(risk_df["symbol"].unique().tolist())

    plot_normalized_performance(daily_df, charts_dir / "1_normalized_price_performance.png")
    plot_risk_reward_ranking(risk_df, charts_dir / "2_risk_vs_return_ranking.png")
    plot_market_anomalies(anomalies_df, all_symbols, charts_dir / "3_market_anomaly_spikes.png")
    plot_hourly_liquidity(liquidity_df, charts_dir / "4_hourly_liquidity_profile.png")
    if not signals_df.empty:
        plot_bullish_bearish_outlook(daily_df, signals_df, charts_dir / "5_bullish_bearish_outlook.png")

    print(f"Generated FinTech Gold analytics charts in {charts_dir}:")
    for p in sorted(charts_dir.glob("*.png")):
        print(f"  - {p.name} ({p.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
