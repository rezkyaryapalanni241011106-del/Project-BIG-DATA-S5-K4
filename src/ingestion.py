"""Tahap 1: unduh data, ingestion CSV mentah, profil, dan EDA awal (100% PySpark)."""
from __future__ import annotations

import os
import shutil
import subprocess
import time
import zipfile
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType

from src import config, schemas
from src.spark_utils import collect_small, save_csv


# --------------------------------------------------------------------------- #
# Unduh dataset
# --------------------------------------------------------------------------- #
def _setup_kaggle_credentials() -> None:
    if os.environ.get("KAGGLE_USERNAME") and os.environ.get("KAGGLE_KEY"):
        return
    kaggle_json = Path.home() / ".kaggle" / "kaggle.json"
    if kaggle_json.exists():
        return
    uploaded = Path("/content/kaggle.json")
    if uploaded.exists():
        kaggle_json.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(uploaded, kaggle_json)
        kaggle_json.chmod(0o600)
        return
    for drive_json in (Path("/content/drive/MyDrive/kaggle.json"),
                       Path("/content/drive/MyDrive/bigdata_rees46/kaggle.json")):
        if drive_json.exists():  # taruh kaggle.json di Drive sekali saja -> tidak perlu mengetik ulang
            kaggle_json.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(drive_json, kaggle_json)
            kaggle_json.chmod(0o600)
            return
    try:  # Colab Secrets (disarankan)
        from google.colab import userdata

        os.environ["KAGGLE_USERNAME"] = userdata.get("KAGGLE_USERNAME")
        os.environ["KAGGLE_KEY"] = userdata.get("KAGGLE_KEY")
        return
    except Exception:
        pass
    try:  # terakhir: tanya langsung (hanya saat benar-benar perlu mengunduh)
        import getpass

        user = input("Kaggle username: ").strip()
        key = getpass.getpass("Kaggle API key: ").strip()
        if user and key:
            os.environ["KAGGLE_USERNAME"], os.environ["KAGGLE_KEY"] = user, key
            return
    except EOFError:
        pass
    raise FileNotFoundError(
        "Kredensial Kaggle tidak ditemukan. Simpan KAGGLE_USERNAME & KAGGLE_KEY di Colab Secrets, "
        "taruh kaggle.json di Google Drive, atau unggah ke /content/."
    )


def download_raw_dataset(raw_dir: str | Path | None = None, filename: str = "2019-Nov.csv",
                         min_bytes: int = config.MIN_RAW_BYTES) -> Path:
    """Unduh 2019-Nov.csv (idempotent: dilewati jika file sudah ada dan ukurannya wajar)."""
    raw_dir = Path(raw_dir or config.RAW_DIR)
    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / filename
    if target.exists() and target.stat().st_size >= min_bytes:
        print(f"Dataset sudah ada: {target} ({target.stat().st_size / 1e9:.2f} GB) - unduhan dilewati.")
        return target

    _setup_kaggle_credentials()
    subprocess.run(
        ["kaggle", "datasets", "download", "-d", config.KAGGLE_DATASET, "-f", filename, "-p", str(raw_dir)],
        check=True,
    )
    for z in raw_dir.glob("*.zip"):
        with zipfile.ZipFile(z) as zf:
            zf.extractall(raw_dir)
        z.unlink()  # hapus arsip agar disk lega
    size = target.stat().st_size
    if size < min_bytes:
        print(f"PERINGATAN: ukuran {size / 1e9:.2f} GB < syarat tugas (> 5 GB).")
    print(f"Selesai: {target} ({size / 1e9:.2f} GB)")
    return target


# --------------------------------------------------------------------------- #
# Ingestion & profil
# --------------------------------------------------------------------------- #
def read_raw(spark, path: str | Path | None = None, sample_rows: int | None = None):
    """Baca CSV mentah dengan skema eksplisit (tanpa inferSchema).
    sample_rows: batasi baris untuk uji cepat saat pengembangan (None = seluruh data)."""
    df = spark.read.csv(str(path or config.RAW_CSV), header=True, schema=schemas.RAW_SCHEMA)
    return df.limit(sample_rows) if sample_rows else df


def profile_dataset(df) -> dict:
    t0 = time.perf_counter()
    total = df.count()
    elapsed = time.perf_counter() - t0
    info = {
        "total_rows": total,
        "n_columns": len(df.columns),
        "n_partitions": df.rdd.getNumPartitions(),
        "count_seconds": round(elapsed, 2),
    }
    print("=== SCHEMA ===")
    df.printSchema()
    print("=== 5 BARIS AWAL ===")
    df.show(5, truncate=False)
    print("=== PROFIL ===")
    for k, v in info.items():
        print(f"{k:<16}: {v:,}" if isinstance(v, int) else f"{k:<16}: {v}")
    return info


def missing_report(df, total_rows: int | None = None) -> pd.DataFrame:
    """Hitung missing value semua kolom dalam SATU pass."""
    total_rows = total_rows or df.count()
    exprs = []
    for field in df.schema.fields:
        c = F.col(field.name)
        if isinstance(field.dataType, DoubleType):
            cond = c.isNull() | F.isnan(c)
        elif isinstance(field.dataType, StringType):
            cond = c.isNull() | (F.trim(c) == "")
        else:  # Long/Int/Timestamp: trim() tidak berlaku, cukup isNull
            cond = c.isNull()
        exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(field.name))
    row = df.select(exprs).collect()[0]
    out = pd.DataFrame({
        "kolom": df.columns,
        "missing_count": [int(row[c] or 0) for c in df.columns],
    })
    out["persentase"] = (out["missing_count"] / total_rows * 100).round(2)
    return out


def eda_event_distribution(df, total_rows: int) -> pd.DataFrame:
    q = (
        df.groupBy("event_type").agg(F.count("*").alias("jumlah"))
        .withColumn("persentase", F.round(F.col("jumlah") / F.lit(total_rows) * 100, 2))
        .orderBy(F.desc("jumlah"))
    )
    return collect_small(q)


def eda_time_price(df) -> pd.DataFrame:
    q = df.select(
        F.min("event_time").alias("waktu_awal"),
        F.max("event_time").alias("waktu_akhir"),
        F.min("price").alias("min_price"),
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.max("price").alias("max_price"),
        F.sum(F.when(F.col("price") <= 0, 1).otherwise(0)).alias("price_lte_zero"),
    )
    return collect_small(q)


def eda_cardinality(df) -> pd.DataFrame:
    q = df.select(
        F.approx_count_distinct("user_id").alias("approx_users"),
        F.approx_count_distinct("user_session").alias("approx_sessions"),
        F.approx_count_distinct("product_id").alias("approx_products"),
        F.approx_count_distinct("brand").alias("approx_brands"),
        F.approx_count_distinct("category_code").alias("approx_categories"),
    )
    return collect_small(q)


def run_eda(df, total_rows: int | None = None, save: bool = True) -> dict[str, pd.DataFrame]:
    """Jalankan seluruh EDA awal, tampilkan, dan simpan ke results/ (untuk laporan)."""
    total_rows = total_rows or df.count()
    out = {
        "missing": missing_report(df, total_rows),
        "event_distribution": eda_event_distribution(df, total_rows),
        "time_price": eda_time_price(df),
        "cardinality": eda_cardinality(df),
    }
    for name, pdf in out.items():
        print(f"\n=== {name.upper()} ===")
        print(pdf.to_string(index=False))
        if save:
            save_csv(pdf, config.RESULTS_DIR / f"eda_{name}.csv")
    return out


def delta_smoke_test(spark, df, path: str | Path | None = None) -> None:
    """Verifikasi Delta Lake: tulis, baca ulang, dan lihat transaction log."""
    path = str(path or (config.DATA_DIR / "test_delta_event_summary"))
    df.groupBy("event_type").count().write.format("delta").mode("overwrite").save(path)
    print("=== BACA ULANG DELTA ===")
    spark.read.format("delta").load(path).orderBy(F.desc("count")).show()
    print("=== DELTA TRANSACTION HISTORY ===")
    spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation").show(truncate=False)

