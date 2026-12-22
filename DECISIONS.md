
---

#### 2) `DECISIONS.md`

```markdown
# Qərar Jurnalı (DECISIONS.md)

**Tələbə:** Nahid Xaliqverdizadə (`M2026201118`) · **Qrup:** M656a

---

## Qərar 1: `spark.sql.shuffle.partitions` dəyərinin seçilməsi (`8` vs `200`)

- **Seçilən qərar:** `spark.sql.shuffle.partitions = 8` (və skew salting üçün nüvə sayına uyğun `12`).
- **Rədd edilən alternativ:** Spark-ın default dəyəri olan `200` (və ya çox kiçik `1–2` dəyəri).
- **Səbəb:** Kompüterim 12 məntiqi nüvəlidir və dataset diskdə ~100 MB-dır. `AQE=OFF` testində `200` partition ilə eyni aqreqasiya `3.972 san` çəkdi, çünki 200 boş/çox kiçik task yaratmaq ciddi scheduler overhead-i yaradır. `8` partition seçdikdə müddət `1.197 san`-ə düşdü (**3.32x sürətlənmə**). `1–2` seçilsəydi, 12 nüvədən istifadə edilməzdi və paralellik itərdi.

---

## Qərar 2: Join strategiyası (`BroadcastHashJoin` vs `SortMergeJoin`)

- **Seçilən qərar:** `F.broadcast(zones)` ilə `BroadcastHashJoin`.
- **Rədd edilən alternativ:** `SortMergeJoin` (broadcast-sız standart join).
- **Səbəb:** `zones_2026201118.csv` cəmi `198` sətir (~2.5 KB) olduğu üçün bütün worker-lərin yaddaşına rahatlıqla kopyalanır və `5,124,298` sətirlik `trips` cədvəlini şəbəkə/disk üzərindən shuffle etməyə ehtiyac qalmır. Ölçmələrimdə qızmış JVM-də `BroadcastHashJoin` `2.150 san`, `SortMergeJoin` isə 2 əlavə `Exchange` + 2 `Sort` mərhələsi səbəbindən `4.662 san` (**2.17x** yavaş) çəkdi.

---

## Qərar 3: Data Lake partition açarı (`trip_date` vs `pickup_zone` / `district`)

- **Seçilən qərar:** Gün üzrə partitionlama — `partitionBy("trip_date")` (`84` qovluq, `168` Parquet faylı).
- **Rədd edilən alternativlər:**
  1. `pickup_zone` üzrə partitionlama (`198` qovluq)
  2. `month` üzrə partitionlama (`3` qovluq)
  3. `trip_id` üzrə partitionlama (yüksək kardinalıq — milyonlarla qovluq)
- **Səbəb:**
  - `pickup_zone` seçilsəydi, `zone_id = 40` təkbaşına `43.29%` data tutduğu üçün fayl ölçüləri kəskin disbalanslı olacaqdı (storage skew).
  - `month` üzrə cəmi 3 qovluq yaranır, gündəlik sorğular üçün 1 ayın bütün datası oxunmalı olur.
  - `trip_date` isə bərabər paylanmışdır (84 gün), vaxt aralığı sorğularında **partition pruning** işləyir (`PartitionFilters: trip_date = 2026-02-14`, 1 günlük sorğu `1.241 san`-dən `0.575 san`-ə düşdü) və "small files" problemi yaratmır.

---

## Qərar 4 (Əlavə): Salting açarı və bucket sayı (`pmod(trip_id, 12)`)

- **Seçilən qərar:** Deterministik `F.pmod(F.col("trip_id"), 12)` ilə 12 bucket-li iki mərhələli aqreqasiya.
- **Rədd edilən alternativ:** `F.rand()` ilə təsadüfi salt və ya `buckets = 100`.
- **Səbəb:** `pmod(trip_id, 12)` təkrarlanan (deterministik) nəticə verir, `12` bucket kompüterin 12 nüvəsi ilə uyğunlaşır və `zone_id = 40`-ın `2.22M` sətrini 12 bərabər hissəyə (~185K sətir/task) bölərək `AQE=OFF` rejimində müddəti `1.688 san`-dən `1.133 san`-ə endirdi.
