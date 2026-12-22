# Həftə 5 — Fərdi Tapşırıq Hesabatı: PySpark, Skew və Data Lake

- **Tələbə:** Nahid Xaliqverdizadə
- **Tələbə ID:** M2026201118 (generasiya açarı: `2026201118`)
- **Qrup:** M656a
- **SparkSession adı:** `w5_2026201118` (`local[*]`)
- **İstifadəçi / Sistem:** `desktop-5mtde95\nahid` · Windows · **12 məntiqi nüvə** · **16 GB RAM (15.71 GB istifadəyə yararlı)**
- **Proqram mühiti:** Python 3.13.5 · OpenJDK 17.0.21.1 (Temurin) · PySpark 4.3.0 · DuckDB 2.0.1

---

## 1. Hazırlıq

`python gen_w5.py 2026201118` əmri ilə fərdi dataset yaradıldı (`trips_2026201118/` daxilində 3 aylıq Parquet faylı və `zones_2026201118.csv`).

- **Ümumi sətir sayı (`trips`):** `5,134,514`
- **Zona sayı (`zones`):** `198`
- **İlkin RDD partition sayı (`rdd.getNumPartitions()`):** `12`
- **Aktiv partition paylanması (`F.spark_partition_id()`):** 6 aktiv partition-da yerləşir (`part 1, 4, 7` = `1,048,576` sətir; `part 2` = `768,124`; `part 5` = `673,493`; `part 8` = `547,169`).

**Sxem (`trips`):**
```text
root
 |-- trip_id: long (nullable = true)
 |-- pickup_ts: timestamp_ntz (nullable = true)
 |-- pickup_zone: long (nullable = true)
 |-- distance_km: double (nullable = true)
 |-- fare: double (nullable = true)
 |-- payment: string (nullable = true)

2. Təmizləmə (Python UDF olmadan)

Bütün təmizləmə əməliyyatları yalnız Spark-ın daxili pyspark.sql.functions funksiyaları ilə icra olundu:

Problem	Tapılan say	Tətbiq edilən qayda
Mənfi və ya sıfır gediş haqqı (fare <= 0)	10,206	F.col("fare") > 0 ilə silindi
Sıfır və ya mənfi məsafə (distance_km <= 0)	10	F.col("distance_km") > 0 ilə silindi
NULL dəyərlər (bütün sütunlar)	0	Yoxlanıldı, boş dəyər yoxdur
Ödəniş üsulu fərqli yazılışı ('CARD ')	1,283,342	F.lower(F.trim(F.col("payment"))) ilə 'card'-a birləşdirildi
Silinən cəmi sətir: 10,216 (0.1990%)
Təmizlənmiş sətir sayı: 5,124,298
Ödəniş üsulu paylanması (təmizləmədən sonra): card: 2,562,188 · app: 1,281,803 · cash: 1,280,307.
3. Join və Aqreqasiya (rayon × gün)

Zonalar cədvəli (198 sətir, ~2.5 KB) kiçik ölçü cədvəli olduğu üçün BroadcastHashJoin ilə birləşdirildi, eyni sorğu Spark SQL ilə yazıldı və spark.sql.autoBroadcastJoinThreshold = -1 edilərək SortMergeJoin ilə müqayisə olundu.

Variant	Fiziki plandakı Join tipi	Müddət (san)	Nəticə sətir sayı
DataFrame API (Broadcast, soyuq JVM)	BroadcastHashJoin Inner BuildRight	4.605	1,008
Spark SQL (/*+ BROADCAST(z) */, qızmış JVM)	BroadcastHashJoin Inner BuildRight	2.150	1,008
Broadcast-sız (autoBroadcast = -1)	SortMergeJoin Inner	4.662	1,008
Nəticə: Bütün 3 variantda nəticələr 100% eynidir (12 rayon × 84 gün = 1,008 sətir).
İzah: BroadcastHashJoin kiçik zones cədvəlini bütün executor-lara göndərir və 5.12M sətirlik trips cədvəlini shuffle etmədən join edir. SortMergeJoin isə planda göründüyü kimi hər iki tərəf üçün Exchange hashpartitioning(200) və Sort əlavə edir, nəticədə qızmış Broadcast variantından 2.17x daha yavaş işləyir.
4. Skew Analizi və Salting

Zona üzrə groupBy("pickup_zone") nəticəsində kəskin paylanma disbalansı aşkarlandı:

Skew yaradan əsas zona: zone_id = 40
Sətir sayı və payı: 2,218,160 sətir — ümumi təmiz datanın 43.29%-i!
Müqayisə: Qalan 197 zonanın hər biri cəmi ~14,700–15,167 sətir (0.29%–0.30%) tutur; yəni zona 40 adi bir zonadan təxminən 148 dəfə böyükdür.
İki mərhələli Salting (SALT_BUCKETS = 12) vs Normal groupBy

Salting zamanı salt = pmod(trip_id, 12) əlavə edilərək əvvəl (pickup_zone, salt) üzrə hissəvi cəm və say hesablandı, 2-ci mərhələdə pickup_zone üzrə birləşdirildi (orta məsafə düzgünlük üçün sum(part_dist) / sum(part_cnt) kimi hesablandı).

Rejim	Normal groupBy (san)	Salted 2-mərhələli (san)	Nəticələr eynidir?
AQE = ON (default)	2.981	4.646	Bəli (True)
AQE = OFF	1.688	1.133	Bəli (True)
Shuffle Skew Demo (repartition, AQE = OFF)	1.832	1.671	Bəli (True)
Spark UI sübutu: screenshots/spark_ui_jobs.png (sessiya adı w5_2026201118), screenshots/spark_ui_skew_stage.png (tək bir task-ın digərlərindən kəskin çox Shuffle Read və vaxt sərf etməsi) və screenshots/spark_ui_salted_stage.png (12 task arasında bərabər bölünmüş 70.1 MiB Shuffle Read).
Müşahidə: AQE=OFF olduqda salting 32.9% daha sürətli işlədi (1.688 → 1.133 san). AQE=ON olduqda isə Spark-ın daxili partial HashAggregate və adaptiv optimallaşdırması kiçik lokal datasetdə salting-in 2-ci shuffle mərhələsinin əlavə yükündən daha az overhead yaratdı.
5. Performans Parametrləri
5A. spark.sql.shuffle.partitions: 200 vs 8 (AQE = OFF)
spark.sql.shuffle.partitions	Müddət (san)	Fərq
200 (default)	3.972	Baza
8	1.197	3.32x daha sürətli

Əsaslandırma: Default 200 dəyəri böyük klasterlər üçündür. 12 nüvəli lokal kompüterdə ~100 MB data üçün 200 kiçik shuffle task-ı planlamaq və yaratmaq böyük scheduler overhead-i yaradır; 8 partition ilə task sayı nüvə sayına uyğunlaşır və icra 3.32 dəfə sürətlənir.

5B. cache() ilə və onsuz (eyni DataFrame-dən 2 aqreqasiya)
Variant	Agg 1 (district × payment)	Agg 2 (pickup_zone)	Cəmi müddət (san)
cache() ONSUZ	2.398	0.960	3.358
cache() İLƏ	4.114 (RAM-a yazma daxil)	0.651 (RAM-dan oxuma)	4.765

Əsaslandırma: cache() 2-ci aqreqasiyanı 32.2% sürətləndirdi (0.960 → 0.651 san). Lakin cəmi 2 sadə aqreqasiya üçün 5.12M sətri RAM-a serializasiya etmək (+1.716 san) 2-ci sorğuda qazanılan vaxtdan (-0.309 san) daha baha başa gəldi. Eyni DataFrame üzərində 6+ dəfə sorğu və ya iterativ əməliyyat aparılsaydı, cache() ümumi müddətdə qazandırardı.

6. Data Lake, Partition Pruning və DuckDB Müqayisəsi
Partition açarı: trip_date (partitionBy("trip_date"))
Yazılma müddəti: 13.839 san
Yaranan qovluq sayı: 84 (trip_date=2026-01-01 .. trip_date=2026-03-28, 3 ay × 28 gün)
Yaranan .parquet fayl sayı: 168 (hər gün qovluğunda 2 fayl)
Partition Pruning Sübutu (trip_date = '2026-02-14')

explain("formatted") çıxışının (1) Scan parquet addımında aşağıdakı sətir görünür:

PartitionFilters: [isnotnull(trip_date#576), (trip_date#576 = 2026-02-14)]

Spark yalnız trip_date=2026-02-14/ qovluğunu oxuyaraq qalan 83 qovluğu tamamilə ötürdü:

1 gün (Partition Pruning): 0.575 san
Bütün 84 gün (Tam Lake oxuma): 1.241 san (2.16x daha sürətli)
Bu data üçün Spark lazım idimi, yoxsa DuckDB kifayət edərdi?
Mühərrik	İş	Müddət (san)	Nəticə
DuckDB 2.0.1	Parquet oxuma + təmizləmə + join + aqreqasiya	0.159	1,008 sətir
PySpark 4.3.0	Eyni sorğu (Broadcast SQL, qızmış JVM)	2.150	1,008 sətir

Yekun: Bu dataset (~5.13M sətir, diskdə ~100 MB) 16 GB RAM-lı tək kompüterə rahat yerləşir. DuckDB JVM başlatma və shuffle overhead-i olmadığı üçün ~13.5x daha sürətli (0.159 san) nəticə verdi — yəni bu həcm üçün DuckDB artıqlaması ilə kifayətdir. Spark yalnız data tək maşının yaddaş/disk həddini aşanda (yüzlərlə GB / TB) və ya paylanmış klaster tələb olunanda zəruri olur.

7. Sınanan "Maraqlı Məsləhətlər" və Öyrənilənlər
df.explain("formatted"): Fiziki planı nömrələnmiş addımlarla oxuyaraq BroadcastHashJoin, SortMergeJoin və PartitionFilters fərqlərini dərhal görməyi öyrəndim.
F.spark_partition_id(): 12 məntiqi partition-dan əslində yalnız 6-nın dolu olduğunu rəqəmlərlə müşahidə etdim.
spark.sparkContext.setJobDescription(...): Spark UI-da hər job-u dərhal adından tanımaq və doğru stage-i tapmaq çox asanlaşdı.
spark.sql.adaptive.enabled = false: AQE-ni söndürməklə həm shuffle.partitions=200 vs 8 fərqini, həm də salting-in təsirini təmiz şəkildə ölçmək mümkün oldu.
DuckDB müqayisəsi: 5 milyon sətirin müasir lokal kompüter üçün "big data" olmadığını öz ölçmələrimlə gördüm.

Maraqlı sualın cavabı: 16 nüvəli kompüterdə 1 task 30 saniyə, qalan 15 task 1 saniyə çəkirsə, bütün stage 30 saniyə çəkir — çünki Spark-da bir stage bütün task-lar tamamlanmadan növbəti mərhələyə keçə bilmir (15 nüvə 29 saniyə boş gözləyir; buna straggler / tail latency problemi deyilir).