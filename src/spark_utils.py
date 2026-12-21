"""Utilitas umum: Java, SparkSession, pengukuran waktu, ukuran folder."""
from __future__ import annotations

import os
import re
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

import pandas as pd

from src import config


def ensure_java(min_major: int = 17) -> None:
    """Spark 4.x butuh Java 17+. Pasang OpenJDK 17 otomatis jika runtime Colab lebih lama."""
    major = 0
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True)
        m = re.search(r'version "(\d+)(?:\.(\d+))?', out.stderr or out.stdout)
        if m:
            major = int(m.group(1))
            if major == 1:  # format lama: 1.8.0
                major = int(m.group(2))
    except FileNotFoundError:
        pass
    if major >= min_major:
        print(f"Java OK (versi mayor {major}).")
        return
    print(f"Java {major or 'tidak ada'} < {min_major}; memasang OpenJDK 17 ...")
    subprocess.run(
        "apt-get -qq update && apt-get -qq install -y openjdk-17-jdk-headless",
        shell=True, check=True,
    )
    os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
    os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]


def get_spark(
    app_name: str,
    driver_memory: str = config.DRIVER_MEMORY,
    shuffle_partitions: int = config.SHUFFLE_PARTITIONS,
    use_delta: bool = True,
    local_dir: str | Path | None = None,
):
    """Buat (atau ambil) SparkSession dengan konfigurasi standar proyek."""
    from pyspark.sql import SparkSession

    if SparkSession.getActiveSession() is not None:
        print("PERINGATAN: SparkSession sudah aktif, konfigurasi memori/shuffle tidak berubah. "
              "Restart runtime bila ingin mengganti.")
    local_dir = Path(local_dir or config.SPARK_TMP)
    local_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.maxResultSize", "1g")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")  # event_hour deterministik
        .config("spark.local.dir", str(local_dir))
        .config("spark.ui.showConsoleProgress", "false")
    )
    if use_delta:
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version} | master={spark.sparkContext.master} | "
          f"cores={spark.sparkContext.defaultParallelism} | delta={use_delta}")
    return spark


@contextmanager
def timer():
    """with timer() as t: ...; lalu baca t.seconds."""
    class _T:
        seconds = 0.0
    t = _T()
    t0 = time.perf_counter()
    try:
        yield t
    finally:
        t.seconds = time.perf_counter() - t0


def dir_size_mb(path: str | Path) -> float:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return round(total / (1024 * 1024), 2)


def count_data_files(path: str | Path) -> int:
    """Jumlah file data (.csv/.parquet), mengabaikan .crc, _SUCCESS, dan _delta_log."""
    n = 0
    for root, dirs, files in os.walk(path):
        dirs[:] = [d for d in dirs if d != "_delta_log"]
        n += sum(1 for f in files if f.endswith((".csv", ".parquet")) and not f.startswith("."))
    return n


def collect_small(df, max_rows: int = 100_000) -> pd.DataFrame:
    """Ubah DataFrame HASIL AGREGASI yang kecil menjadi pandas.

    Sengaja tidak memakai toPandas() pada data mentah: fungsi ini menolak data
    yang lebih besar dari max_rows (aturan emas proyek: tidak ada konversi
    Pandas pada dataset besar)."""
    rows = df.limit(max_rows + 1).collect()
    if len(rows) > max_rows:
        raise ValueError(f"Hasil > {max_rows} baris; ini bukan tabel ringkasan. Agregasi dulu di Spark.")
    return pd.DataFrame([r.asDict() for r in rows], columns=df.columns)


def save_csv(pdf: pd.DataFrame, path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(path, index=False)
    return path
