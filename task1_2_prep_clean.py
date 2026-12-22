import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Windows-da Spark worker-lərin düzgün Python-u tapması üçün
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

STUDENT_ID = "2026201118"
TRIPS_PATH = f"trips_{STUDENT_ID}"
ZONES_PATH = f"zones_{STUDENT_ID}.csv"

def main():
    t0 = time.perf_counter()

    # 1. Hazırlıq: local[*] rejimində w5_<ID> adlı SparkSession
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(f"w5_{STUDENT_ID}")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    # --- TAPŞIRIQ 1: HAZIRLIQ ---
    sc.setJobDescription("Addım 1 — oxuma, say və sxem")
    trips_raw = spark.read.parquet(TRIPS_PATH)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(ZONES_PATH)

    total_rows = trips_raw.count()
    num_parts = trips_raw.rdd.getNumPartitions()

    print("=" * 60)
    print(f"TAPŞIRIQ 1 — HAZIRLIQ (App: w5_{STUDENT_ID})")
    print("=" * 60)
    print(f"Ümumi sətir sayı (trips): {total_rows:,}")
    print(f"Zona sayı (zones):        {zones.count():,}")
    print(f"Partition sayı (RDD):     {num_parts}")
    print("\nSxem (trips):")
    trips_raw.printSchema()

    # Maraqlı məsləhət: spark_partition_id() ilə partition paylanması
    sc.setJobDescription("Addım 1 — partition paylanması")
    print("Hər partition-da sətir sayı:")
    (
        trips_raw
        .withColumn("part_id", F.spark_partition_id())
        .groupBy("part_id")
        .count()
        .orderBy("part_id")
        .show(50, truncate=False)
    )

    # --- TAPŞIRIQ 2: TƏMİZLƏMƏ (Python UDF olmadan) ---
    sc.setJobDescription("Addım 2 — problemli sətirlərin auditi")
    audit = trips_raw.agg(
        F.sum(F.when(F.col("fare") <= 0, 1).otherwise(0)).alias("fare_le_0"),
        F.sum(F.when(F.col("fare").isNull(), 1).otherwise(0)).alias("fare_null"),
        F.sum(F.when(F.col("distance_km") <= 0, 1).otherwise(0)).alias("dist_le_0"),
        F.sum(F.when(F.col("distance_km").isNull(), 1).otherwise(0)).alias("dist_null"),
        F.sum(F.when(F.col("pickup_ts").isNull(), 1).otherwise(0)).alias("ts_null"),
        F.sum(F.when(F.col("pickup_zone").isNull(), 1).otherwise(0)).alias("zone_null"),
        F.sum(F.when(F.col("payment").isNull(), 1).otherwise(0)).alias("payment_null"),
    ).collect()[0]

    print("=" * 60)
    print("TAPŞIRIQ 2 — TƏMİZLƏMƏ")
    print("=" * 60)
    print(f"fare <= 0:         {audit['fare_le_0']:,}")
    print(f"fare NULL:         {audit['fare_null']:,}")
    print(f"distance_km <= 0:  {audit['dist_le_0']:,}")
    print(f"distance_km NULL:  {audit['dist_null']:,}")
    print(f"pickup_ts NULL:    {audit['ts_null']:,}")
    print(f"pickup_zone NULL:  {audit['zone_null']:,}")
    print(f"payment NULL:      {audit['payment_null']:,}")

    sc.setJobDescription("Addım 2 — payment yazılışları (əvvəl)")
    print("\nÖdəniş üsulu yazılışları (Təmizləmədən ƏVVƏL — dırnaq içi boşluqlara diqqət):")
    (
        trips_raw
        .groupBy(F.concat(F.lit("'"), F.col("payment"), F.lit("'")).alias("payment_raw"))
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    # Qayda: fare > 0 və distance_km > 0 olanları saxla, payment-i trim + lower et
    sc.setJobDescription("Addım 2 — təmizləmə tətbiqi")
    trips_clean = (
        trips_raw
        .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
    )

    clean_rows = trips_clean.count()
    removed_rows = total_rows - clean_rows

    print(f"Təmizlənmiş sətir sayı: {clean_rows:,}")
    print(f"Silinən etibarsız sətir: {removed_rows:,} ({removed_rows / total_rows * 100:.4f}%)")

    print("\nÖdəniş üsulu yazılışları (Təmizləmədən SONRA):")
    trips_clean.groupBy("payment").count().orderBy(F.desc("count")).show(truncate=False)

    print(f"Ümumi icra müddəti: {time.perf_counter() - t0:.2f} san")
    spark.stop()

if __name__ == "__main__":
    main()
