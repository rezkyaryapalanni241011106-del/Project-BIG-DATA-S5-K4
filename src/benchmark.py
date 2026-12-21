"""Tahap 3: benchmark format penyimpanan (CSV vs Parquet vs Delta) dan Pandas vs PySpark.

Prinsip agar benchmark adil dan bisa dipertanggungjawabkan di sesi Q&A:
  * data yang diuji = keluaran ETL asli (bukan data sintetis), dibaca dari disk lokal;
  * skema CSV eksplisit (tanpa inferSchema yang menambah 1 pass baca);
  * 'baca' diukur dengan aksi yang memaksa scan penuh (noop write), bukan count()
    (count() pada Parquet cukup dari metadata footer sehingga tidak mewakili waktu baca);
  * tiap query: 1x warm-up (dibuang) + N pengulangan, dilaporkan median dan minimum;
  * layout file sama untuk CSV/Parquet/Delta; Parquet terpartisi dipisah sebagai eksperimen sendiri.
"""
from __future__ import annotations

import gc
import statistics
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from src import config, schemas
from src.etl import write_format
from src.spark_utils import count_data_files, dir_size_mb, save_csv

LABELS = {
    "csv": "CSV",
    "parquet": "Parquet",
    "delta": "Delta Lake",
    "parquet_by_date": "Parquet (partisi event_date)",
}


# --------------------------------------------------------------------------- #
# Pemuat data
# --------------------------------------------------------------------------- #
def load_dataset(spark, fmt: str, path: str | Path):
    if fmt == "csv":
        return spark.read.option("header", True).schema(schemas.ETL_SCHEMA).csv(str(path))
    if fmt in ("parquet", "parquet_by_date"):
        return spark.read.parquet(str(path))
    if fmt == "delta":
        return spark.read.format("delta").load(str(path))
    raise ValueError(fmt)


def pick_target_date(df) -> str:
    """Tanggal tengah rentang data (untuk query filter / partition pruning)."""
    lo, hi = df.select(F.min("event_date"), F.max("event_date")).first()
    return str(lo + (hi - lo) / 2)


# --------------------------------------------------------------------------- #
# Query yang diukur (semuanya PySpark DataFrame API)
# --------------------------------------------------------------------------- #
def q_full_scan(df, **_):
    """Scan seluruh kolom tanpa mengumpulkan hasil ke driver."""
    df.write.format("noop").mode("overwrite").save()


def q_agg(df, **_):
    """Agregasi 2 kolom -> column pruning menguntungkan Parquet/Delta."""
    df.groupBy("event_type").agg(F.count("*").alias("cnt"), F.avg("price").alias("avg_price")).collect()


def q_filter_date(df, target_date, **_):
    """Filter 1 hari -> partition pruning / min-max statistik."""
    df.filter(F.col("event_date") == F.lit(target_date).cast("date")) \
        .agg(F.count("*"), F.sum("price")).collect()


def q_heavy(df, **_):
    """Agregasi berat dengan shuffle: distinct user & sesi per jam."""
    df.groupBy("event_hour").agg(
        F.approx_count_distinct("user_id").alias("users"),
        F.approx_count_distinct("user_session").alias("sessions"),
    ).collect()


QUERIES = {
    "full_scan_s": q_full_scan,
    "agg_s": q_agg,
    "filter_date_s": q_filter_date,
    "heavy_s": q_heavy,
}


def time_runs(fn, repeats: int = 3, warmup: int = 1) -> list[float]:
    for _ in range(warmup):
        fn()
    runs = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t0)
    return runs


# --------------------------------------------------------------------------- #
# Benchmark baca & query
# --------------------------------------------------------------------------- #
def run_read_benchmark(spark, paths: dict | None = None, formats: tuple | None = None,
                       repeats: int = 3, warmup: int = 1, target_date: str | None = None,
                       save: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Kembalikan (summary_wide, detail_long). summary_wide cocok untuk grafik & README."""
    paths = paths or config.PATHS
    formats = formats or tuple(k for k in ("csv", "parquet", "delta", "parquet_by_date")
                               if k in paths and Path(paths[k]).exists())
    long_rows, wide_rows = [], []
    for fmt in formats:
        df = load_dataset(spark, fmt, paths[fmt])
        target = target_date or pick_target_date(df)
        row = {
            "format": LABELS[fmt],
            "rows": df.count(),
            "partitions": df.rdd.getNumPartitions(),
            "files": count_data_files(paths[fmt]),
            "size_mb": dir_size_mb(paths[fmt]),
        }
        for qname, fn in QUERIES.items():
            runs = time_runs(lambda: fn(df, target_date=target), repeats, warmup)
            row[qname] = round(statistics.median(runs), 3)
            long_rows.append({"format": LABELS[fmt], "query": qname, "median_s": round(statistics.median(runs), 3),
                              "min_s": round(min(runs), 3), "runs": ";".join(f"{r:.3f}" for r in runs)})
            print(f"  {LABELS[fmt]:<30} {qname:<14} median={row[qname]:>8.3f}s")
        wide_rows.append(row)
    summary, detail = pd.DataFrame(wide_rows), pd.DataFrame(long_rows)
    if save:
        save_csv(summary, config.RESULTS_DIR / "benchmark_summary.csv")
        save_csv(detail, config.RESULTS_DIR / "benchmark_read_detail.csv")
    return summary, detail


# --------------------------------------------------------------------------- #
# Benchmark tulis (dari sampel gold yang sama untuk semua format)
# --------------------------------------------------------------------------- #
def run_write_benchmark(spark, source_path: str | None = None, out_dir: str | Path | None = None,
                        formats: tuple = ("csv", "parquet", "delta"), fraction: float = 0.2,
                        num_files: int | None = None, seed: int = 42, save: bool = True) -> pd.DataFrame:
    """Tulis sampel acak (seed tetap) yang identik ke tiap format.
    baseline_s = waktu membaca+sampling saja (noop), agar overhead baca bisa dikurangkan."""
    source_path = source_path or config.PATHS["parquet"]
    out_dir = Path(out_dir or config.BENCH_DIR)
    df = spark.read.parquet(str(source_path))
    if fraction < 1:
        df = df.sample(False, fraction, seed)
    rows = df.count()
    t0 = time.perf_counter()
    q_full_scan(df)
    baseline = time.perf_counter() - t0

    out = []
    for fmt in formats:
        path = out_dir / f"write_{fmt}"
        secs = write_format(df, fmt, path, num_files=num_files)
        size = dir_size_mb(path)
        out.append({"format": LABELS[fmt], "rows": rows, "baseline_s": round(baseline, 3),
                    "write_s": round(secs, 3), "size_mb": size,
                    "mb_per_s": round(size / secs, 2) if secs else None})
        print(f"  {LABELS[fmt]:<12} write={secs:8.2f}s size={size:9.2f} MB")
    result = pd.DataFrame(out)
    if save:
        save_csv(result, config.RESULTS_DIR / "benchmark_write.csv")
    return result


# --------------------------------------------------------------------------- #
# Pandas (single-node) vs PySpark (terdistribusi) pada CSV mentah yang sama
# --------------------------------------------------------------------------- #
def run_pandas_vs_spark(spark, raw_csv: str | Path | None = None,
                        sizes: tuple = (500_000, 1_000_000, 2_000_000, 5_000_000),
                        total_rows: int | None = None, repeats: int = 2,
                        max_ram_fraction: float = 0.35, save: bool = True) -> pd.DataFrame:
    """Baca N baris pertama + groupBy(event_type) dengan Pandas dan PySpark (end-to-end).
    Ukuran Pandas dibatasi RAM; estimasi memori seluruh dataset dihitung agar terlihat mengapa
    Pandas tidak mampu memproses data penuh."""
    raw_csv = str(raw_csv or config.RAW_CSV)
    try:
        import psutil
        avail = psutil.virtual_memory().available
    except Exception:
        avail = None

    rows, bytes_per_row = [], None
    for n in sizes:
        if avail and bytes_per_row and n * bytes_per_row > avail * max_ram_fraction:
            print(f"  N={n:,}: dilewati (estimasi RAM Pandas melebihi {max_ram_fraction:.0%} RAM tersedia)")
            continue
        pd_runs, mem = [], 0
        for _ in range(repeats):
            t0 = time.perf_counter()
            pdf = pd.read_csv(raw_csv, nrows=n)
            pdf.groupby("event_type").agg(cnt=("price", "count"), avg_price=("price", "mean"))
            pd_runs.append(time.perf_counter() - t0)
            mem = int(pdf.memory_usage(deep=True).sum())
            del pdf
            gc.collect()
        bytes_per_row = mem / n

        def spark_job():
            (spark.read.csv(raw_csv, header=True, schema=schemas.RAW_SCHEMA).limit(n)
             .groupBy("event_type").agg(F.count("*"), F.avg("price")).collect())

        sp_runs = time_runs(spark_job, repeats, warmup=0)
        rows.append({
            "n_rows": n,
            "pandas_s": round(statistics.median(pd_runs), 3),
            "spark_s": round(statistics.median(sp_runs), 3),
            "pandas_mem_mb": round(mem / 1024 / 1024, 1),
            "est_pandas_full_gb": round(bytes_per_row * total_rows / 1e9, 2) if total_rows else None,
        })
        print(f"  N={n:>10,}  pandas={rows[-1]['pandas_s']:>8.2f}s  spark={rows[-1]['spark_s']:>8.2f}s  "
              f"pandas_mem={rows[-1]['pandas_mem_mb']:.0f} MB")
    result = pd.DataFrame(rows)
    if save:
        save_csv(result, config.RESULTS_DIR / "benchmark_pandas_vs_spark.csv")
    return result
