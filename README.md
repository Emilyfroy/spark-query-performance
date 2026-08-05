# Spark Query Performance

Three connected PySpark studies on the same question: **what actually makes a distributed query faster?** A storage-format benchmark on TPC-H, a modular ETL pipeline over two real datasets, and a set of controlled experiments on join strategy and memory configuration.

Academic team project — B.Sc. Industrial Engineering & Management, Data Science specialisation (2026). Team of three; my own work is described under [My contribution](#my-contribution).

## Headline findings

| # | Finding | Evidence |
|---|---------|----------|
| 1 | **Storage format is the biggest single lever.** Parquet answered the same queries 3–5× faster than CSV | At scale factor 1.5: distinct-count 2 s vs 10 s, group-and-order 4 s vs 12 s, join-group-order 4 s vs 13 s |
| 2 | **The format gap widens with data volume** — it is not a fixed overhead | CSV group-and-order grows 4 → 6 → 12 s across scale factors 0.5 → 1 → 1.5, while Parquet grows 1 → 2 → 4 s |
| 3 | **Broadcasting the small side of a join was worth 3.7×** | Median of 3 runs: broadcast hash join 2.16 s vs shuffle hash 6.85 s vs sort-merge 8.00 s, joining a 65 K-row table to a 948 K-row table |
| 4 | **Memory tuning did nothing measurable at this scale.** Driver memory, persist level and memory fractions all moved run time by less than the measurement noise | Spread across 1–4 GB driver memory: 0.86 s. Across three persist levels: 1.05 s. Across nine memory-fraction combinations: 1.32 s. Run-to-run noise on identical configuration: ±0.5 s |

Finding 4 is the one worth dwelling on. The intuitive move when a Spark job is slow is to give it more memory. On this workload that produced nothing — while choosing the right file format and the right join strategy produced multiples. Caching was actually *slower* than not caching, because the data is read once and there is nothing to reuse.

## Repository layout

```
benchmark/     Study 1 — TPC-H storage-format benchmark (CSV vs Parquet vs Snappy Parquet)
pipeline/      Study 2 — five-stage ETL pipeline + 8 business queries on Olist and ATP tennis
performance/   Study 3 — controlled join-strategy and memory experiments
```

Each module has its own README with the data it needs and how to run it.

---

## Study 1 — Storage format benchmark (`benchmark/`)

TPC-H data is generated at three scale factors (0.5, 1, 1.5) and written in three variants: CSV, uncompressed Parquet, and Snappy-compressed Parquet. Three query shapes then run against each variant, and every timing is recorded to a SQLite monitoring database and exported to Excel.

| Query | CSV | Parquet | Snappy Parquet |
|---|---|---|---|
| Distinct count on an id column | 10 s | 2 s | 2 s |
| Group and order (single table) | 12 s | 5 s | 4 s |
| Join, group and order (two tables) | 13 s | 4 s | 4 s |

*Scale factor 1.5. Reading the `lineitem` table alone took 19 s from CSV and under 1 s from Parquet.*

Snappy compression cost nothing measurable in query time while reducing file size — the compression is splittable and the decompression is cheaper than the I/O it saves.

## Study 2 — ETL pipeline (`pipeline/`)

A five-stage pipeline over two independent databases — the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and the [Jeff Sackmann ATP tennis dataset](https://github.com/JeffSackmann/tennis_atp) — ending in eight business queries.

```
filter → count → validate → transform → query
```

- **filter** — keeps only the columns and records the queries need, and documents raw vs. filtered dimensions
- **count** — data-quality measurements per variable type: null ratios, distinct counts, outlier ratios
- **validate** — de-duplication, type reduction (Long → Integer → Short where values allow), missing-value handling, outlier removal
- **transform** — feature engineering: order totals, delivery days, tournament and birth years, player names
- **query** — eight business queries, from single-table aggregations to a three-table join with a window function

Two decisions in the pipeline are worth reading, because both are the kind of thing that silently corrupts results if handled carelessly:

**Singles vs doubles matches.** The tennis `matches` table interleaves singles rows (`winner_*` columns) with doubles rows (`winner1`/`winner2`/…), about 2.8% of the table. In every singles row the doubles columns are empty and vice versa, and several doubles columns carry shifted values and wrong types in the source. Since every business query is about individual players, doubles rows and columns are dropped — and the size of that reduction is documented rather than left implicit. See [`stages/filter.py`](pipeline/stages/filter.py).

**Outlier removal only on measures.** Outlier filtering is applied to quantitative *measure* columns (prices, freight) and deliberately not to identifiers or dates. An "outlying" id or date is not a measurement error, and removing those rows would bias the data rather than clean it. See [`stages/validate.py`](pipeline/stages/validate.py).

A third case appears at query level: a handful of historical tennis records carry birth dates that place a player's win before their birth. That cannot be caught by single-table cleaning, so [`stages/query.py`](pipeline/stages/query.py) applies a documented plausibility filter on the engineered age.

## Study 3 — Join strategy and memory (`performance/`)

Four controlled experiments on the run time of two business queries over a 948 K-row joined table.

### Join strategies

| Strategy | Physical operator (verified in the plan) | Median of 3 runs |
|---|---|---|
| Broadcast hash join | `BroadcastHashJoin` | **2.16 s** |
| Shuffle hash join | `ShuffledHashJoin` | 6.85 s |
| Sort-merge join | `SortMergeJoin` | 8.00 s |

The joined tables are `matches` (947,720 rows × 81 columns, 25.9 MB) and `players` (65,019 rows × 8 columns, 1.3 MB). Broadcasting the 19×-smaller side avoids shuffling the large one, which is where the difference comes from.

Getting this measurement right required more care than the numbers suggest:

- **Adaptive Query Execution is disabled** (`spark.sql.adaptive.enabled=false`), otherwise Spark silently overrides the forced strategy at run time and all three configurations measure the same plan.
- **The physical operator is read back from `explain()`** and saved to [`results/join_plans.txt`](performance/results/join_plans.txt), so the table above reports what Spark actually did rather than what the hint requested.
- **An untimed warm-up run** precedes the measurements, so the first strategy is not penalised for cold OS file cache.
- **Each strategy is measured three times and the median is reported**, because single runs on this workload vary by several tenths of a second.

### Memory and persistence

| Experiment | Range tested | Spread in run time |
|---|---|---|
| Driver memory | 1 g → 4 g | 6.36 → 7.22 s |
| Persist storage level | none / `MEMORY_ONLY` / `DISK_ONLY` | 7.14 / 8.19 / 7.90 s |
| Memory fractions | 9 combinations of `memory.fraction` × `storageFraction` | 6.51 → 7.83 s |

**None of these spreads is larger than the noise floor.** Repeated runs of an identical configuration in the join experiment varied by up to 0.5 s, and the three tables above move within roughly twice that. The honest reading is *no measurable effect at this data scale*, not a ranking — and specifically, the apparent trend of "more driver memory is slower" should not be interpreted as real.

Two caveats stated plainly: these three experiments were measured once per configuration, unlike the join experiment which used three runs and a median; and at 26 MB the working set fits comfortably in memory at every setting tested, so the experiment has little room to show a difference. A larger dataset would be needed to make these knobs matter.

Every configuration runs in a **separate process with a fresh JVM**, because `spark.driver.memory` cannot be changed after the JVM starts — a subtlety that silently invalidates this kind of benchmark if the runs share a session. The mechanism is the `QUERIES_*` environment-variable override documented in [`scripts/queries.py`](performance/scripts/queries.py).

---

## Measurement environment

PySpark 3.5.1, Java 21, `master=local[*]`, on a 2-core / 7 GB Linux machine. Every reported time is the total for both business queries together, in seconds. Absolute numbers are machine-dependent; the ratios between configurations are the result.

The Study 2 pipeline has since been re-run on PySpark 4.1.1 / Java 21 and reproduces all eight committed query results exactly — see [`pipeline/README.md`](pipeline/README.md).

## Running it

```bash
pip install -r requirements.txt
```

Each module documents its own data requirements. The datasets are not committed — TPC-H is generated locally by `benchmark/generateTPCH.py`, and the Olist and ATP tennis datasets are downloaded from the links in [`pipeline/README.md`](pipeline/README.md).

## My contribution

Team project of three. I worked on the ETL pipeline stages and the query set in Study 2, and on the join-strategy and memory experiments in Study 3, including the measurement methodology — AQE handling, plan verification, warm-up and repeated runs — and the analysis of which results survive the noise floor.

## Tech stack

PySpark (DataFrame API, SQL hints, window functions, storage levels) · Parquet · TPC-H · SQLite · openpyxl · matplotlib
