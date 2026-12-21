"""Tahap 2: ETL terdistribusi (bronze CSV -> silver bersih -> gold diperkaya -> 3 format).

Semua transformasi memakai PySpark DataFrame API / Spark SQL (aturan emas tugas).
Setiap tahap idempotent: bila keluarannya sudah ada, tahap dilewati kecuali force=True,
sehingga aman dijalankan ulang setelah Colab terputus."""
from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from src import config, schemas
from src.ingestion import read_raw
from src.spark_utils import collect_small, dir_size_mb, save_csv, timer


# --------------------------------------------------------------------------- #
# Transformasi
# --------------------------------------------------------------------------- #
def parse_event_time(df):
    """event_time 'yyyy-MM-dd HH:mm:ss UTC' -> event_ts (timestamp), event_date, event_hour.
    try_to_timestamp -> baris berformat salah menjadi NULL (Spark 4 memakai ANSI mode: to_timestamp
    biasa akan melempar error dan menghentikan seluruh job)."""
    ts = F.try_to_timestamp(F.regexp_replace(F.col("event_time"), r"\s*UTC$", ""), F.lit("yyyy-MM-dd HH:mm:ss"))
    return (
        df.withColumn("event_ts", ts)
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.hour("event_ts"))
        .drop("event_time")
    )


def quality_report(df_raw) -> pd.DataFrame:
    """Berapa baris yang dibuang oleh tiap aturan pembersihan (1 pass atas data mentah)."""
    d = parse_event_time(df_raw)
    bad_price = F.col("price").isNull() | (F.col("price") <= 0)
    valid = F.col("user_session").isNotNull() & F.col("event_ts").isNotNull() & ~bad_price
    row = d.agg(
        F.count(F.lit(1)).alias("raw_rows"),
        F.sum(F.when(F.col("user_session").isNull(), 1).otherwise(0)).alias("null_user_session"),
        F.sum(F.when(F.col("event_ts").isNull(), 1).otherwise(0)).alias("invalid_event_time"),
        F.sum(F.when(bad_price, 1).otherwise(0)).alias("price_null_or_lte_zero"),
        F.sum(F.when(valid, 1).otherwise(0)).alias("rows_after_filters"),
    ).collect()[0]
    return pd.DataFrame([{k: int(row[k] or 0) for k in row.asDict()}])


def clean(df_raw):
    """Silver layer: parsing waktu, imputasi 'unknown', buang baris tidak valid, deduplikasi."""
    return (
        parse_event_time(df_raw)
        .fillna({"category_code": "unknown", "brand": "unknown"})
        .dropna(subset=["user_session", "event_ts"])
        .filter(F.col("price") > 0)
        .dropDuplicates()
    )


def enrich(df_clean):
    """Gold layer: pecah kategori + JOIN dengan statistik per produk (broadcast join)."""
    parts = F.split(F.col("category_code"), r"\.")
    df = (
        df_clean
        .withColumn("main_category", F.coalesce(F.try_element_at(parts, F.lit(1)), F.lit("unknown")))
        .withColumn("sub_category", F.coalesce(F.try_element_at(parts, F.lit(2)), F.lit("unknown")))
    )
    product_stats = df.groupBy("product_id").agg(
        F.count("*").alias("product_total_events"),
        F.round(F.avg("price"), 2).alias("product_avg_price"),
    )
    return df.join(F.broadcast(product_stats), on="product_id", how="left").select(*schemas.FINAL_COLUMNS)


def build_summaries(spark, df_gold) -> dict:
    """Tabel ringkasan kecil untuk visualisasi (Spark SQL + DataFrame API)."""
    df_gold.createOrReplaceTempView("ecommerce_events")
    hourly = spark.sql("""
        SELECT event_hour,
               COUNT(*) AS total_events,
               SUM(CASE WHEN event_type = 'view'     THEN 1 ELSE 0 END) AS total_views,
               SUM(CASE WHEN event_type = 'cart'     THEN 1 ELSE 0 END) AS total_carts,
               SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS total_purchases,
               ROUND(SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END), 2) AS total_revenue
        FROM ecommerce_events
        GROUP BY event_hour
        ORDER BY event_hour
    """)
    category = (
        df_gold.groupBy("main_category", "event_type")
        .agg(F.count("*").alias("jumlah_event"), F.round(F.sum("price"), 2).alias("total_nilai"))
        .orderBy(F.desc("jumlah_event"))
    )
    daily = (
        df_gold.groupBy("event_date")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchases"),
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)), 2).alias("total_revenue"),
            F.approx_count_distinct("user_id").alias("approx_users"),
        )
        .orderBy("event_date")
    )
    funnel = (
        df_gold.groupBy("event_type")
        .agg(F.count("*").alias("jumlah_event"), F.approx_count_distinct("user_session").alias("approx_sessions"))
        .orderBy(F.desc("jumlah_event"))
    )
    top_brands = (
        df_gold.filter((F.col("event_type") == "purchase") & (F.col("brand") != "unknown"))
        .groupBy("brand")
        .agg(F.count("*").alias("total_purchases"), F.round(F.sum("price"), 2).alias("total_revenue"))
        .orderBy(F.desc("total_revenue"))
        .limit(15)
    )
    return {"hourly": hourly, "category": category, "daily": daily, "funnel": funnel, "top_brands": top_brands}


def save_summaries(summaries: dict, out_dir: str | Path | None = None) -> dict[str, pd.DataFrame]:
    out_dir = Path(out_dir or config.SUMMARY_DIR)
    result = {}
    for name, sdf in summaries.items():
        pdf = collect_small(sdf)
        save_csv(pdf, out_dir / f"summary_{name}.csv")
        result[name] = pdf
        print(f"  ringkasan '{name}': {len(pdf)} baris -> {out_dir / f'summary_{name}.csv'}")
    return result


# --------------------------------------------------------------------------- #
# Penulisan multi-format
# --------------------------------------------------------------------------- #
def is_written(path: str | Path) -> bool:
    p = Path(path)
    return p.exists() and ((p / "_SUCCESS").exists() or (p / "_delta_log").exists())


def write_format(df, fmt: str, path: str | Path, partition_by: str | None = None,
                 num_files: int | None = None, mode: str = "overwrite") -> float:
    """Tulis df ke 'csv' | 'parquet' | 'delta'. Mengembalikan durasi (detik).
    partition_by: partisi fisik per kolom (mis. 'event_date') untuk partition pruning.
    num_files   : atur jumlah file keluaran (repartition) bila perlu mengontrol ukuran file."""
    if fmt not in ("csv", "parquet", "delta"):
        raise ValueError(f"Format tidak dikenal: {fmt}")
    if partition_by:
        df = df.repartition(partition_by)  # satu kelompok file per nilai partisi (hindari ribuan file kecil)
    elif num_files:
        df = df.repartition(num_files)
    writer = df.write.mode(mode)
    if partition_by:
        writer = writer.partitionBy(partition_by)
    with timer() as t:
        if fmt == "csv":
            writer.option("header", True).csv(str(path))
        elif fmt == "parquet":
            writer.parquet(str(path))
        else:
            writer.format("delta").save(str(path))
    return t.seconds


# --------------------------------------------------------------------------- #
# Orkestrasi
# --------------------------------------------------------------------------- #
def run_etl(spark, raw_path: str | Path | None = None, paths: dict | None = None,
            formats: tuple = ("delta", "csv"), partitioned_parquet: bool = True,
            sample_rows: int | None = None, force: bool = False,
            run_quality: bool = True, summaries: bool = True, on_done=None) -> dict:
    """Jalankan pipeline ETL end-to-end.

    bronze : CSV mentah
    silver : staging_clean (Parquet) - hasil clean() + dedup
    gold   : parquet (utama) + format lain untuk benchmark (delta, csv, parquet_by_date)

    on_done(key): callback tanpa-argumen-lain yang dipanggil SETELAH tiap tahap selesai/dilewati
    ('quality','staging_clean','parquet','delta','csv','parquet_by_date','results'); dipakai
    DriveCheckpoint.on_done untuk langsung mengirim hasil tahap itu ke Google Drive.
    """
    paths = paths or config.PATHS
    report: dict = {"write_seconds": {}}
    done = on_done or (lambda key: None)

    # 0. Laporan kualitas data (berapa baris dibuang oleh tiap aturan)
    # data mentah dibaca HANYA saat dibutuhkan: pada sesi lanjutan (Parquet dipulihkan dari Drive)
    # file CSV 9 GB tidak perlu ada sama sekali.
    def raw():
        return read_raw(spark, raw_path, sample_rows)

    quality_file = config.RESULTS_DIR / "etl_quality_report.csv"
    if run_quality and (force or not quality_file.exists()):
        print("[0] Laporan kualitas data mentah ...")
        quality = quality_report(raw())
        save_csv(quality, quality_file)
        report["quality"] = quality
        print(quality.to_string(index=False))
        done("quality")

    # 1. Silver: bersihkan + deduplikasi -> Parquet staging
    if force or not is_written(paths["staging_clean"]):
        print("[1] Cleaning + dedup -> staging (silver) ...")
        report["write_seconds"]["staging_clean"] = write_format(clean(raw()), "parquet", paths["staging_clean"])
    else:
        print("[1] staging sudah ada - dilewati")
    done("staging_clean")

    # 2. Gold: pengayaan + JOIN dibaca dari staging (tidak menghitung ulang dedup)
    if force or not is_written(paths["parquet"]):
        print("[2] Enrichment + JOIN -> gold Parquet ...")
        df_enriched = enrich(spark.read.parquet(paths["staging_clean"]))
        report["write_seconds"]["parquet_incl_enrichment"] = write_format(df_enriched, "parquet", paths["parquet"])
    else:
        print("[2] gold Parquet sudah ada - dilewati")
    done("parquet")

    # 3. Format lain ditulis dari sumber yang SAMA (gold Parquet) agar adil
    df_ready = spark.read.parquet(paths["parquet"])
    for fmt in formats:
        if force or not is_written(paths[fmt]):
            print(f"[3] Menulis {fmt} ...")
            report["write_seconds"][fmt] = write_format(df_ready, fmt, paths[fmt])
        else:
            print(f"[3] {fmt} sudah ada - dilewati")
        done(fmt)
    if partitioned_parquet:
        if force or not is_written(paths["parquet_by_date"]):
            print("[3] Menulis Parquet terpartisi event_date ...")
            report["write_seconds"]["parquet_by_date"] = write_format(
                df_ready, "parquet", paths["parquet_by_date"], partition_by="event_date")
        else:
            print("[3] parquet_by_date sudah ada - dilewati")
        done("parquet_by_date")

    # 4. Ringkasan akhir
    report["clean_rows"] = df_ready.count()  # Parquet: dari metadata, cepat
    if "quality" in report:
        q = report["quality"].iloc[0]
        report["duplicates_removed"] = int(q["rows_after_filters"] - report["clean_rows"])
        save_csv(pd.DataFrame([{**q.to_dict(), "clean_rows": report["clean_rows"],
                                "duplicates_removed": report["duplicates_removed"]}]), quality_file)
    sizes = {k: dir_size_mb(v) for k, v in paths.items() if Path(v).exists()}
    report["sizes_mb"] = sizes
    # gabungkan dengan catatan waktu dari run sebelumnya (mis. dipulihkan dari Drive), jangan ditimpa kosong
    times_file = config.RESULTS_DIR / "etl_write_times.csv"
    times = {}
    if times_file.exists():
        old = pd.read_csv(times_file)
        times = dict(zip(old["tahap"], old["detik"]))
    times.update({k: round(v, 2) for k, v in report["write_seconds"].items()})
    save_csv(pd.DataFrame([{"tahap": k, "detik": v} for k, v in times.items()], columns=["tahap", "detik"]), times_file)
    save_csv(pd.DataFrame([{"lokasi": k, "size_mb": v} for k, v in sizes.items()]),
             config.RESULTS_DIR / "etl_output_sizes.csv")

    if summaries:
        print("[4] Tabel ringkasan untuk visualisasi ...")
        report["summaries"] = save_summaries(build_summaries(spark, df_ready))

    done("results")
    print(f"\nSelesai. Baris bersih: {report['clean_rows']:,}")
    return report


# --------------------------------------------------------------------------- #
# Cadangan ke Google Drive (opsional) - agar tidak ETL ulang bila runtime Colab reset
# --------------------------------------------------------------------------- #
def backup_to_drive(drive_dir: str | Path, keys: tuple = ("parquet",), paths: dict | None = None) -> None:
    """Salin gold Parquet (~beberapa GB) ke Drive. Jangan salin CSV (terlalu besar untuk kuota 15 GB)."""
    paths = paths or config.PATHS
    for k in keys:
        dst = Path(drive_dir) / Path(paths[k]).name
        shutil.copytree(paths[k], dst, dirs_exist_ok=True)
        print(f"Cadangan: {paths[k]} -> {dst}")


def restore_from_drive(drive_dir: str | Path, keys: tuple = ("parquet",), paths: dict | None = None) -> None:
    paths = paths or config.PATHS
    for k in keys:
        src = Path(drive_dir) / Path(paths[k]).name
        if src.exists() and not is_written(paths[k]):
            shutil.copytree(src, paths[k], dirs_exist_ok=True)
            print(f"Dipulihkan: {src} -> {paths[k]}")
