"""Tahap 4: grafik untuk laporan & README. Hanya memakai pandas/matplotlib pada tabel
RINGKASAN kecil (hasil agregasi Spark), bukan data mentah."""
from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

from src import config

PALETTE = {
    "CSV": "#6c757d",
    "Parquet": "#1f77b4",
    "Delta Lake": "#2ca02c",
    "Parquet (partisi event_date)": "#ff7f0e",
    "Pandas": "#d62728",
    "PySpark": "#1f77b4",
}
FALLBACK = ["#6c757d", "#1f77b4", "#2ca02c", "#ff7f0e", "#9467bd"]


def _colors(labels):
    return [PALETTE.get(l, FALLBACK[i % len(FALLBACK)]) for i, l in enumerate(labels)]


def _save(fig, name: str, out_dir: str | Path | None = None) -> Path:
    out_dir = Path(out_dir or config.FIGURES_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name}.png"
    fig.savefig(path, dpi=200, bbox_inches="tight")
    return path


def _bar(ax, labels, values, title, ylabel, fmt="{:.2f}"):
    bars = ax.bar(labels, values, color=_colors(labels))
    ax.set_title(title, fontsize=11)
    ax.set_ylabel(ylabel)
    ax.tick_params(axis="x", rotation=20)
    plt.setp(ax.get_xticklabels(), ha="right")
    ax.bar_label(bars, labels=[fmt.format(v) for v in values], fontsize=8, padding=2)
    ax.margins(y=0.15)


# --------------------------------------------------------------------------- #
# Benchmark
# --------------------------------------------------------------------------- #
def plot_benchmark_overview(summary: pd.DataFrame, out_dir=None):
    """Ukuran penyimpanan + 4 waktu query, per format (semua baris adalah data Spark yang sama)."""
    panels = [("size_mb", "Ukuran di disk (MB)", "MB", "{:,.0f}"),
              ("full_scan_s", "Scan penuh semua kolom (s)", "detik", "{:.2f}"),
              ("agg_s", "Agregasi 2 kolom (s)", "detik", "{:.2f}"),
              ("filter_date_s", "Filter 1 hari (s)", "detik", "{:.2f}"),
              ("heavy_s", "Agregasi berat + shuffle (s)", "detik", "{:.2f}")]
    panels = [p for p in panels if p[0] in summary.columns]
    fig, axes = plt.subplots(2, 3, figsize=(16, 8))
    fig.suptitle("Benchmark Format Penyimpanan - REES46 (hasil ETL)", fontsize=14, fontweight="bold")
    for ax, (col, title, yl, fmt) in zip(axes.ravel(), panels):
        _bar(ax, summary["format"].tolist(), summary[col].tolist(), title, yl, fmt)
    for ax in axes.ravel()[len(panels):]:
        ax.axis("off")
    fig.tight_layout()
    _save(fig, "benchmark_overview", out_dir)
    return fig


def plot_write_benchmark(write_df: pd.DataFrame, out_dir=None):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    fig.suptitle("Benchmark Tulis (sampel identik)", fontsize=13, fontweight="bold")
    _bar(axes[0], write_df["format"].tolist(), write_df["write_s"].tolist(), "Waktu tulis (s)", "detik", "{:.1f}")
    _bar(axes[1], write_df["format"].tolist(), write_df["size_mb"].tolist(), "Ukuran hasil tulis (MB)", "MB", "{:,.0f}")
    fig.tight_layout()
    _save(fig, "benchmark_write", out_dir)
    return fig


def plot_pandas_vs_spark(df: pd.DataFrame, out_dir=None):
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
    fig.suptitle("Pandas vs PySpark pada CSV mentah yang sama", fontsize=13, fontweight="bold")
    x = df["n_rows"] / 1e6
    axes[0].plot(x, df["pandas_s"], "o-", color=PALETTE["Pandas"], label="Pandas")
    axes[0].plot(x, df["spark_s"], "s-", color=PALETTE["PySpark"], label="PySpark")
    axes[0].set(xlabel="Jumlah baris (juta)", ylabel="Waktu baca + agregasi (s)", title="Waktu eksekusi")
    axes[0].legend()
    axes[0].grid(alpha=0.3)
    axes[1].plot(x, df["pandas_mem_mb"], "o-", color=PALETTE["Pandas"])
    axes[1].set(xlabel="Jumlah baris (juta)", ylabel="Memori DataFrame Pandas (MB)", title="Kebutuhan RAM Pandas")
    axes[1].grid(alpha=0.3)
    if "est_pandas_full_gb" in df and df["est_pandas_full_gb"].notna().any():
        est = df["est_pandas_full_gb"].dropna().iloc[-1]
        axes[1].annotate(f"Estimasi seluruh data: ~{est:.1f} GB", xy=(0.03, 0.9), xycoords="axes fraction", fontsize=9)
    fig.tight_layout()
    _save(fig, "benchmark_pandas_vs_spark", out_dir)
    return fig


# --------------------------------------------------------------------------- #
# Insight bisnis dari ETL
# --------------------------------------------------------------------------- #
def plot_hourly(hourly: pd.DataFrame, out_dir=None):
    fig, ax1 = plt.subplots(figsize=(11, 4.8))
    ax1.bar(hourly["event_hour"], hourly["total_events"] / 1e6, color="#1f77b4", alpha=0.8)
    ax1.set(xlabel="Jam (UTC)", ylabel="Total event (juta)", title="Aktivitas dan Pendapatan per Jam")
    ax1.set_xticks(range(0, 24))
    ax2 = ax1.twinx()
    ax2.plot(hourly["event_hour"], hourly["total_revenue"] / 1e6, "o-", color="#d62728", label="Pendapatan (juta)")
    ax2.set_ylabel("Pendapatan purchase (juta)")
    ax2.legend(loc="upper right")
    fig.tight_layout()
    _save(fig, "hourly_activity", out_dir)
    return fig


def plot_funnel(funnel: pd.DataFrame, out_dir=None):
    order = {"view": 0, "cart": 1, "purchase": 2}
    f = funnel.assign(o=funnel["event_type"].map(order)).sort_values("o")
    fig, ax = plt.subplots(figsize=(7, 4.5))
    bars = ax.barh(f["event_type"], f["jumlah_event"] / 1e6, color=["#1f77b4", "#ff7f0e", "#2ca02c"][:len(f)])
    ax.invert_yaxis()
    ax.set(xlabel="Jumlah event (juta)", title="Funnel View -> Cart -> Purchase")
    base = f["jumlah_event"].iloc[0]
    ax.bar_label(bars, labels=[f"{v / 1e6:.2f} jt ({v / base:.1%})" for v in f["jumlah_event"]], padding=3, fontsize=9)
    ax.margins(x=0.25)
    fig.tight_layout()
    _save(fig, "funnel", out_dir)
    return fig


def plot_daily(daily: pd.DataFrame, out_dir=None):
    fig, axes = plt.subplots(2, 1, figsize=(12, 7), sharex=True)
    d = pd.to_datetime(daily["event_date"])
    axes[0].plot(d, daily["total_events"] / 1e6, color="#1f77b4")
    axes[0].set(ylabel="Event per hari (juta)", title="Tren Harian Nov 2019")
    axes[1].plot(d, daily["total_revenue"] / 1e6, color="#2ca02c")
    axes[1].set(ylabel="Pendapatan (juta)", xlabel="Tanggal")
    for ax in axes:
        ax.grid(alpha=0.3)
    fig.tight_layout()
    _save(fig, "daily_trend", out_dir)
    return fig


def plot_top_categories(category: pd.DataFrame, event_type: str = "purchase", top: int = 10, out_dir=None):
    c = category[category["event_type"] == event_type].nlargest(top, "jumlah_event").iloc[::-1]
    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.barh(c["main_category"], c["jumlah_event"] / 1e3, color="#1f77b4")
    ax.set(xlabel=f"Jumlah event {event_type} (ribu)", title=f"Top {top} Kategori Utama ({event_type})")
    ax.bar_label(bars, fmt="%.0f", padding=2, fontsize=8)
    fig.tight_layout()
    _save(fig, f"top_categories_{event_type}", out_dir)
    return fig


def plot_top_brands(brands: pd.DataFrame, out_dir=None):
    b = brands.sort_values("total_revenue").tail(15)
    fig, ax = plt.subplots(figsize=(8, 6))
    bars = ax.barh(b["brand"], b["total_revenue"] / 1e6, color="#2ca02c")
    ax.set(xlabel="Pendapatan purchase (juta)", title="Top 15 Brand berdasarkan Pendapatan")
    ax.bar_label(bars, fmt="%.1f", padding=2, fontsize=8)
    fig.tight_layout()
    _save(fig, "top_brands", out_dir)
    return fig
