import os
import sys
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

STUDENT_ID = "2026201118"
TRIPS_PATH = f"trips_{STUDENT_ID}"
SALT_BUCKETS = 12  # Kompüterdəki 12 məntiqi nüvəyə uyğun

def run_normal_groupby(df):
    return (
        df.groupBy("pickup_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
        )
        .orderBy("pickup_zone")
    )

def run_salted_groupby(df, buckets=SALT_BUCKETS):
    # Mərhələ 1: Deterministik salt (0..buckets-1) əlavə edib hissəvi aqreqasiya
    stage1 = (
        df.withColumn("salt", F.pmod(F.col("trip_id"), F.lit(buckets)))
        .groupBy("pickup_zone", "salt")
        .agg(
            F.count("*").alias("part_cnt"),
            F.sum("fare").alias("part_fare"),
            F.sum("distance_km").alias("part_dist"),
        )
    )
    # Mərhələ 2: Salt-ı atıb yekun aqreqasiya (orta = ümumi məsafə / ümumi say!)
    stage2 = (
        stage1.groupBy("pickup_zone")
        .agg(
            F.sum("part_cnt").alias("trip_count"),
            F.round(F.sum("part_fare"), 2).alias("total_revenue"),
            F.round(F.sum("part_dist") / F.sum("part_cnt"), 3).alias("avg_distance_km"),
        )
        .orderBy("pickup_zone")
    )
    return stage2

def main():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(f"w5_{STUDENT_ID}")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    trips_clean = (
        spark.read.parquet(TRIPS_PATH)
        .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
    )

    # JVM warmup (ədalətli ölçmə üçün)
    sc.setJobDescription("Addım 4 — warmup")
    total_clean = trips_clean.count()

    # 1. Skew-a səbəb olan zonanı tap
    sc.setJobDescription("Addım 4 — Skew analizi (Top 10 zona)")
    zone_stats = (
        trips_clean.groupBy("pickup_zone")
        .agg(F.count("*").alias("trip_count"))
        .withColumn("share_pct", F.round(F.col("trip_count") / F.lit(total_clean) * 100, 2))
        .orderBy(F.desc("trip_count"))
    )

    print("=" * 60)
    print("TAPŞIRIQ 4 — SKEW ANALİZİ (Top 10 zona)")
    print("=" * 60)
    zone_stats.show(10, truncate=False)

    top_row = zone_stats.first()
    print(f"Skew yaradan əsas zona: zone_id={top_row['pickup_zone']} | "
          f"Sətir: {top_row['trip_count']:,} | Pay: {top_row['share_pct']}%")

    # 2. AQE AÇIQ (default) vs AQE BAĞLI — Normal groupBy və Salting müqayisəsi
    # Skew-un Spark UI-da task müddətlərində aydın görünməsi üçün repartition(12, "pickup_zone") ilə də ölçürük
    results = {}

    for aqe_flag in ["true", "false"]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe_flag)
        label = "AQE=ON" if aqe_flag == "true" else "AQE=OFF"

        # Normal groupBy
        sc.setJobDescription(f"Addım 4 — Normal groupBy ({label})")
        t0 = time.perf_counter()
        res_norm = run_normal_groupby(trips_clean).collect()
        t_norm = time.perf_counter() - t0

        # Salted 2-mərhələli groupBy
        sc.setJobDescription(f"Addım 4 — Salted groupBy ({label}, buckets={SALT_BUCKETS})")
        t0 = time.perf_counter()
        res_salt = run_salted_groupby(trips_clean, SALT_BUCKETS).collect()
        t_salt = time.perf_counter() - t0

        # Skew-u Spark UI-da aydın göstərən shuffle (repartition by pickup_zone + count)
        if aqe_flag == "false":
            sc.setJobDescription("Addım 4 — SKEW DEMO (repartition by pickup_zone, AQE=OFF)")
            t0 = time.perf_counter()
            _ = (
                trips_clean.repartition(12, "pickup_zone")
                .groupBy("pickup_zone")
                .agg(
                    F.count("*").alias("trip_count"),
                    F.sum("fare").alias("total_revenue"),
                    F.avg("distance_km").alias("avg_distance_km"),
                )
                .collect()
            )
            t_skew_demo = time.perf_counter() - t0
            results["skew_demo_aqe_off"] = t_skew_demo

            sc.setJobDescription(f"Addım 4 — SALTED DEMO (repartition by zone+salt, buckets={SALT_BUCKETS})")
            t0 = time.perf_counter()
            _ = (
                trips_clean.withColumn("salt", F.pmod(F.col("trip_id"), F.lit(SALT_BUCKETS)))
                .repartition(12, "pickup_zone", "salt")
                .groupBy("pickup_zone", "salt")
                .agg(F.count("*").alias("c"), F.sum("fare").alias("f"), F.sum("distance_km").alias("d"))
                .groupBy("pickup_zone")
                .agg(F.sum("c"), F.sum("f"), F.sum("d") / F.sum("c"))
                .collect()
            )
            t_salt_demo = time.perf_counter() - t0
            results["salt_demo_aqe_off"] = t_salt_demo

        # Nəticələrin eyniliyini yoxla
        same = (res_norm == res_salt)
        results[label] = (t_norm, t_salt, same)

    print("\n" + "=" * 60)
    print("TAPŞIRIQ 4 — MÜDDƏT MÜQAYİSƏSİ")
    print("=" * 60)
    for label in ["AQE=ON", "AQE=OFF"]:
        t_norm, t_salt, same = results[label]
        print(f"[{label}] Normal groupBy: {t_norm:.3f} san | Salted groupBy: {t_salt:.3f} san | Eynidirmi? {same}")
    print(f"[Skew Shuffle Demo (AQE=OFF)]  Skew-lu: {results['skew_demo_aqe_off']:.3f} san | "
          f"Salted: {results['salt_demo_aqe_off']:.3f} san")

    print("\n" + "=" * 60)
    print("SPARK UI AÇIQDIR: http://localhost:4040")
    print("1) Jobs səhifəsini screenshot et -> screenshots/spark_ui_jobs.png")
    print("   (Yuxarıda 'w5_2026201118' adı mütləq görünsün!)")
    print("2) 'Addım 4 — SKEW DEMO' job-una kliklə -> Stage-ə gir ->")
    print("   'Summary Metrics' (task müddətləri) screenshot et -> screenshots/spark_ui_skew_stage.png")
    print("=" * 60)
    input("Screenshot-ları çəkib bitirəndə Enter bas...")

    spark.stop()

if __name__ == "__main__":
    main()
