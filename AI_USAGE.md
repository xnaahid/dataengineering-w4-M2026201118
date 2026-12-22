# Süni İntellekt İstifadə Bəyannaməsi (AI_USAGE.md)

**Tələbə:** Nahid Xaliqverdizadə (`M2026201118`) · **Qrup:** M656a  
**İstifadə olunan alət:** Google Gemini (AI köməkçi)

---

## 1. Harada və necə istifadə olundu?

1. **Mühitin qurulması və Windows xətalarının aradan qaldırılması:**
   - Java 17 (Temurin OpenJDK) quraşdırılması, Python `.venv` və `pyspark`/`duckdb` paketlərinin yoxlanması üçün addım-addım əmrlərin hazırlanmasında istifadə olundu.
   - Windows-da PySpark Parquet yazma testi zamanı çıxan `Python worker failed to connect back` (Microsoft Store `python3` alias xətası) və Hadoop `winutils.exe` / `hadoop.dll` konfiqurasiyasının həllində yardım alındı (`PYSPARK_PYTHON` və `PYSPARK_DRIVER_PYTHON` dəyişənlərinin `.venv`-ə yönləndirilməsi).
   - `gen_w5.py` skriptinin `int(sys.argv[1])` tələbinə görə `M2026201118` əvəzinə rəqəmsal `2026201118` ötürülməsi barədə xəbərdarlıq alındı.

2. **Git iş axınının düzəldilməsi:**
   - `.gitignore` faylı səhv adlandırıldığı üçün izləməyə düşən data fayllarını diskdən silmədən Git-dən çıxarmaq (`git rm -r --cached`) və 5+ mənalı commit strukturunu qurmaq üçün əmrlər yoxlandı.

3. **PySpark və DuckDB skriptlərinin strukturlaşdırılması:**
   - Tapşırıqların ayrı-ayrı oxunaqlı skriptlərə (`task1_2_prep_clean.py`, `task3_join.py`, `task4_skew.py`, `task5_6_perf_lake.py`) bölünməsi, `explain("formatted")`, `setJobDescription()`, iki mərhələli salting (xüsusilə `avg` üçün `sum(part_dist)/sum(part_cnt)` düsturu) və Spark UI screenshot mərhələsinin təşkilində AI-dan istifadə olundu.

4. **Hesabatların (`REPORT.md`, `DECISIONS.md`) redaktəsi:**
   - Yalnız öz kompüterimdə icra edilmiş real ölçmə nəticələrinin cədvəl və strukturlaşdırılmış Markdown formatına salınmasında istifadə olundu.

---

## 2. Müstəqil icra və yoxlama

- Bütün skriptlər şəxsən öz kompüterimdə (`desktop-5mtde95\nahid`, 12 nüvə, 16 GB RAM) öz fərdi ID-m (`2026201118`) ilə yaradılmış dataset üzərində icra edilmişdir.
- Bütün rəqəmlər (sətir sayları, `zone_id = 40` və `43.29%` skew payı, join/salting/shuffle/cache/DuckDB müddətləri, fiziki planlar) real terminal çıxışlarından götürülmüşdür.
- Spark UI görüntüləri (`http://localhost:4040`, app adı `w5_2026201118`) şəxsən brauzerdən çəkilmişdir.
- Hər bir kod blokunu, fiziki plan addımını (`BroadcastHashJoin`, `SortMergeJoin`, `Exchange`, `HashAggregate`, `PartitionFilters`) və parametr dəyişikliyinin təsirini şifahi müdafiədə izah etməyə hazıram.
