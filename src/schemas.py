"""Skema Spark (dipisah dari config.py agar notebook visualisasi tidak membutuhkan PySpark)."""
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --------------------------------------------------------------------------- #
# Skema
# --------------------------------------------------------------------------- #
RAW_SCHEMA = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", LongType(), True),
    StructField("category_id", LongType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", LongType(), True),
    StructField("user_session", StringType(), True),
])

# Skema keluaran ETL (urutan kolom = urutan saat ditulis). Dipakai juga untuk
# membaca ulang CSV hasil ETL tanpa inferSchema (inferSchema = 1 pass ekstra
# dan membuat benchmark baca CSV tidak adil).
ETL_SCHEMA = StructType([
    StructField("product_id", LongType(), True),
    StructField("event_type", StringType(), True),
    StructField("category_id", LongType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", LongType(), True),
    StructField("user_session", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("event_date", DateType(), True),
    StructField("event_hour", IntegerType(), True),
    StructField("main_category", StringType(), True),
    StructField("sub_category", StringType(), True),
    StructField("product_total_events", LongType(), True),
    StructField("product_avg_price", DoubleType(), True),
])
FINAL_COLUMNS = ETL_SCHEMA.fieldNames()
