import os
import sys
import time
import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

STUDENT_ID = "2026201118"
TRIPS_PATH = f"trips_{STUDENT_ID}"
ZONES_PATH = f"zones_{STUDENT_ID}.csv"
LAKE_PATH = f"lake_{STUDENT_ID}"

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

    # Warmup
    sc.setJobDescription("Addım 5 — warmup")
    _ = trips_clean.count()

    # ==========================================================
    # TAPŞIRIQ 5A: spark.sql.shuffle.partitions = 200 vs 8
    # (AQE=false qoyuruq ki, Spark 200-ü özü avtomatik azaltmasın)
    # ==========================================================
    print("=" * 60)
    print("TAPŞIRIQ 5A — shuffle.partitions: 200 vs 8 (AQE=OFF)")
    print("=" * 60)
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    for p in [200, 8]:
        spark.conf.set("spark.sql.shuffle.partitions", str(p))
        sc.setJobDescription(f"Addım 5A — shuffle.partitions={p}")
        t0 = time.perf_counter()
        res = (
            trips_clean
            .join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
            .groupBy("district", "trip_date")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.sum("fare"), 2).alias("total_revenue"),
                F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
            )
            .collect()
        )
        dt = time.perf_counter() - t0
        print(f"shuffle.partitions = {p:>3} -> {dt:.3f} san (nəticə: {len(res)} sətir)")

    # AQE-ni yenidən aktiv edək və shuffle.partitions=8 saxlayaq
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    # ==========================================================
    # TAPŞIRIQ 5B: cache() İLƏ vs ONSUZ (eyni DataFrame-dən 2 aqreqasiya)
    # ==========================================================
    print("\n" + "=" * 60)
    print("TAPŞIRIQ 5B — cache() ONSUZ vs cache() İLƏ (2 aqreqasiya)")
    print("=" * 60)

    enriched = (
        trips_clean
        .join(F.broadcast(zones), trips_clean.pickup_zone == zones.zone_id, "inner")
        .select("trip_id", "trip_date", "pickup_zone", "district", "distance_km", "fare", "payment")
    )

    # 1) Cache ONSUZ
    sc.setJobDescription("Addım 5B — No cache: Agg 1 (district x payment)")
    t0 = time.perf_counter()
    _ = enriched.groupBy("district", "payment").agg(F.count("*"), F.sum("fare")).collect()
    t1_no = time.perf_counter() - t0

    sc.setJobDescription("Addım 5B — No cache: Agg 2 (pickup_zone)")
    t0 = time.perf_counter()
    _ = enriched.groupBy("pickup_zone").agg(F.count("*"), F.avg("distance_km")).collect()
    t2_no = time.perf_counter() - t0

    print(f"Cache ONSUZ -> Agg 1: {t1_no:.3f} san | Agg 2: {t2_no:.3f} san | Cəmi: {t1_no + t2_no:.3f} san")

    # 2) Cache İLƏ
    enriched_cached = enriched.cache()

    sc.setJobDescription("Addım 5B — Cached: Agg 1 (cache doldurur)")
    t0 = time.perf_counter()
    _ = enriched_cached.groupBy("district", "payment").agg(F.count("*"), F.sum("fare")).collect()
    t1_ca = time.perf_counter() - t0

    sc.setJobDescription("Addım 5B — Cached: Agg 2 (RAM-dan oxuyur)")
    t0 = time.perf_counter()
    _ = enriched_cached.groupBy("pickup_zone").agg(F.count("*"), F.avg("distance_km")).collect()
    t2_ca = time.perf_counter() - t0

    print(f"Cache İLƏ   -> Agg 1: {t1_ca:.3f} san | Agg 2: {t2_ca:.3f} san | Cəmi: {t1_ca + t2_ca:.3f} san")
    enriched_cached.unpersist()

    # ==========================================================
    # TAPŞIRIQ 6: DATA LAKE (gün üzrə partitionlanmış Parquet + Pruning)
    # ==========================================================
    print("\n" + "=" * 60)
    print("TAPŞIRIQ 6 — DATA LAKE (partitionBy trip_date)")
    print("=" * 60)
    sc.setJobDescription("Addım 6 — Parquet partitionBy(trip_date) yazma")
    t0 = time.perf_counter()
    (
        enriched
        .write
        .mode("overwrite")
        .partitionBy("trip_date")
        .parquet(LAKE_PATH)
    )
    t_write = time.perf_counter() - t0

    # Neçə qovluq və neçə .parquet faylı yarandı?
    partition_dirs = [
        d for d in os.listdir(LAKE_PATH)
        if os.path.isdir(os.path.join(LAKE_PATH, d)) and d.startswith("trip_date=")
    ]
    parquet_files = []
    for root, _, files in os.walk(LAKE_PATH):
        for f in files:
            if f.endswith(".parquet"):
                parquet_files.append(os.path.join(root, f))

    print(f"Yazılma müddəti:             {t_write:.3f} san")
    print(f"Yaranan partition qovluğu:   {len(partition_dirs)}")
    print(f"Yaranan .parquet fayl sayı:  {len(parquet_files)}")

    # Partition Pruning yoxlaması (1 günü filtrləyən sorğu)
    sc.setJobDescription("Addım 6 — Partition Pruning (2026-02-14)")
    lake_df = spark.read.parquet(LAKE_PATH)
    one_day_q = (
        lake_df
        .filter(F.col("trip_date") == "2026-02-14")
        .groupBy("district")
        .agg(F.count("*").alias("trip_count"), F.round(F.sum("fare"), 2).alias("revenue"))
        .orderBy("district")
    )

    print("\nFİZİKİ PLAN — PARTITION PRUNING (trip_date = 2026-02-14):")
    one_day_q.explain("formatted")

    t0 = time.perf_counter()
    one_day_rows = one_day_q.collect()
    t_one_day = time.perf_counter() - t0
    print(f"1 gün (partition pruning) sorğu müddəti: {t_one_day:.3f} san ({len(one_day_rows)} rayon)")

    # Tam cədvəldən bütün günlər üzrə eyni aqreqasiya (müqayisə üçün)
    sc.setJobDescription("Addım 6 — Lake tam oxuma (bütün günlər)")
    t0 = time.perf_counter()
    all_days_rows = (
        lake_df
        .groupBy("district", "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
        )
        .collect()
    )
    t_spark_full = time.perf_counter() - t0
    print(f"Bütün 84 gün (Spark Lake oxuma) müddəti: {t_spark_full:.3f} san ({len(all_days_rows)} sətir)")

    spark.stop()

    # ==========================================================
    # TAPŞIRIQ 6 (Davamı): DUCKDB MÜQAYİSƏSİ
    # ==========================================================
    print("\n" + "=" * 60)
    print("TAPŞIRIQ 6 — DUCKDB vs PYSPARK MÜQAYİSƏSİ")
    print("=" * 60)
    con = duckdb.connect()
    t0 = time.perf_counter()
    duck_res = con.execute(f"""
        SELECT
            z.district,
            CAST(t.pickup_ts AS DATE) AS trip_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.fare), 2) AS total_revenue,
            ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM read_parquet('{TRIPS_PATH}/*.parquet') t
        INNER JOIN read_csv_auto('{ZONES_PATH}') z
            ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
        GROUP BY z.district, CAST(t.pickup_ts AS DATE)
        ORDER BY z.district, trip_date
    """).fetchall()
    t_duck = time.perf_counter() - t0
    con.close()

    print(f"DuckDB (oxuma + təmizləmə + join + agg): {t_duck:.3f} san ({len(duck_res)} sətir)")
    print(f"Spark (Broadcast SQL, qızmış JVM):       2.150 san (Tapşırıq 3-dən)")
    print(f"DuckDB sürət üstünlüyü:                  ~{2.150 / t_duck:.1f}x daha sürətli")

if __name__ == "__main__":
    main()
