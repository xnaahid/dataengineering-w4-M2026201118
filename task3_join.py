
import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

STUDENT_ID = "2026201118"
TRIPS_PATH = f"trips_{STUDENT_ID}"
ZONES_PATH = f"zones_{STUDENT_ID}.csv"

def main():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(f"w5_{STUDENT_ID}")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    trips_raw = spark.read.parquet(TRIPS_PATH)
    zones = spark.read.option("header", True).option("inferSchema", True).csv(ZONES_PATH)

    trips_clean = (
        trips_raw
        .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
        .withColumn("trip_date", F.to_date("pickup_ts"))
    )

    # 1. BROADCAST JOIN (DataFrame API)
    sc.setJobDescription("Addım 3 — Broadcast Join (DataFrame API)")
    df_broadcast = (
        trips_clean
        .join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
        .groupBy("district", "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
        )
        .orderBy("district", "trip_date")
    )

    print("=" * 60)
    print("FİZİKİ PLAN — BROADCAST JOIN (explain('formatted'))")
    print("=" * 60)
    df_broadcast.explain("formatted")

    t0 = time.perf_counter()
    res_broadcast = df_broadcast.collect()
    t_broadcast = time.perf_counter() - t0
    print(f"Broadcast Join müddəti: {t_broadcast:.3f} san | Nəticə sətir sayı: {len(res_broadcast)}")
    df_broadcast.show(10, truncate=False)

    # 2. SPARK SQL (eyni sorğu)
    sc.setJobDescription("Addım 3 — Spark SQL (Broadcast)")
    trips_clean.createOrReplaceTempView("trips_clean")
    zones.createOrReplaceTempView("zones")

    df_sql = spark.sql("""
        SELECT /*+ BROADCAST(z) */
            z.district,
            t.trip_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.fare), 2) AS total_revenue,
            ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM trips_clean t
        INNER JOIN zones z
            ON t.pickup_zone = z.zone_id
        GROUP BY z.district, t.trip_date
        ORDER BY z.district, t.trip_date
    """)

    t0 = time.perf_counter()
    res_sql = df_sql.collect()
    t_sql = time.perf_counter() - t0
    print(f"Spark SQL müddəti:      {t_sql:.3f} san | Nəticə sətir sayı: {len(res_sql)}")
    print(f"DataFrame API == Spark SQL nəticəsi eynidirmi? {res_broadcast == res_sql}")

    # 3. BROADCAST-SIZ JOIN (SortMergeJoin)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sc.setJobDescription("Addım 3 — SortMergeJoin (Broadcast söndürülüb)")

    df_no_broadcast = (
        trips_clean
        .join(zones, trips_clean.pickup_zone == zones.zone_id, "inner")
        .groupBy("district", "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
        )
        .orderBy("district", "trip_date")
    )

    print("=" * 60)
    print("FİZİKİ PLAN — BROADCAST-SIZ JOIN (SortMergeJoin)")
    print("=" * 60)
    df_no_broadcast.explain("formatted")

    t0 = time.perf_counter()
    res_no_bc = df_no_broadcast.collect()
    t_no_bc = time.perf_counter() - t0

    print("=" * 60)
    print("TAPŞIRIQ 3 — MÜQAYİSƏ XÜLASƏSİ")
    print("=" * 60)
    print(f"BroadcastHashJoin (DF API):  {t_broadcast:.3f} san")
    print(f"BroadcastHashJoin (SQL):     {t_sql:.3f} san")
    print(f"SortMergeJoin (No BC):       {t_no_bc:.3f} san")
    print(f"Fərq (SortMerge / Broadcast): {t_no_bc / t_broadcast:.2f}x")
    print(f"Nəticələr tam eynidirmi?     {res_broadcast == res_no_bc}")

    spark.stop()

if __name__ == "__main__":
    main()
