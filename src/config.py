"""Konfigurasi terpusat proyek. Semua path, skema, dan parameter Spark ada di sini
supaya notebook 01-04 memakai nilai yang sama (tidak ada lagi path/angka yang berbeda
antar-notebook)."""
from __future__ import annotations

import os
from pathlib import Path

# --------------------------------------------------------------------------- #
# Lokasi
# --------------------------------------------------------------------------- #
REPO_ROOT = Path(__file__).resolve().parents[1]
IS_COLAB = Path("/content").exists()

# Data besar disimpan di disk lokal Colab (BUKAN Google Drive: I/O Drive lambat
# dan akan merusak hasil benchmark). Bisa diganti lewat variabel lingkungan.
DATA_DIR = Path(os.environ.get("REES46_DATA_DIR", "/content/data" if IS_COLAB else REPO_ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"
RAW_CSV = RAW_DIR / "2019-Nov.csv"
PROCESSED_DIR = DATA_DIR / "processed"
BENCH_DIR = DATA_DIR / "benchmark"
SPARK_TMP = DATA_DIR / "spark_tmp"

PATHS = {
    "staging_clean": str(PROCESSED_DIR / "staging_events_clean"),  # silver
    "parquet": str(PROCESSED_DIR / "events_parquet"),              # gold
    "delta": str(PROCESSED_DIR / "events_delta"),                  # gold
    "csv": str(PROCESSED_DIR / "events_csv"),                      # gold
    "parquet_by_date": str(PROCESSED_DIR / "events_parquet_by_date"),  # gold, partitionBy(event_date)
}

RESULTS_DIR = REPO_ROOT / "results"
SUMMARY_DIR = RESULTS_DIR / "summaries"
FIGURES_DIR = RESULTS_DIR / "figures"

KAGGLE_DATASET = "mkechinov/ecommerce-behavior-data-from-multi-category-store"
MIN_RAW_BYTES = 5_000_000_000  # syarat tugas: dataset > 5000 MB

# --------------------------------------------------------------------------- #
# Parameter Spark (Colab: ~12 GiB RAM, 2 core)
# --------------------------------------------------------------------------- #
DRIVER_MEMORY = "7g"
SHUFFLE_PARTITIONS = 200
