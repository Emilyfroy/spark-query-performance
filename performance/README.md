# Study 3 — Join strategy and memory configuration

Four controlled experiments on the run time of two business queries over a 948 K-row joined table. One knob mattered a great deal; three did not matter at all.

## Join strategies

| Strategy | Physical operator (read back from the plan) | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|---|
| Broadcast hash join | `BroadcastHashJoin` | 2.32 | 2.06 | 2.16 | **2.16 s** |
| Shuffle hash join | `ShuffledHashJoin` | 6.85 | 6.57 | 7.18 | 6.85 s |
| Sort-merge join | `SortMergeJoin` | 11.21 | 8.00 | 7.17 | 8.00 s |

Joining `matches` (947,720 rows × 81 columns, 25.9 MB) to `players` (65,019 rows × 8 columns, 1.3 MB). Broadcasting the 19×-smaller side avoids shuffling the large one.

Four things had to be true for these numbers to mean anything:

1. **AQE disabled.** With `spark.sql.adaptive.enabled` left on, Spark rewrites the join at run time and all three configurations quietly measure the same plan.
2. **The operator verified, not assumed.** Each run's `explain()` output is parsed for the actual join operator and saved to [`results/join_plans.txt`](results/join_plans.txt) — a hint is a request, not a guarantee.
3. **A warm-up run that is not timed**, so the first strategy measured is not charged for cold OS file cache.
4. **Three runs, median reported.** Note the sort-merge spread: 11.21 → 8.00 → 7.17. A single run would have overstated it by 40%.

## Memory and persistence

| Experiment | Configurations | Result spread |
|---|---|---|
| Driver memory | 1 g, 2 g, 3 g, 4 g | 6.36 → 7.22 s |
| Persist storage level | none, `MEMORY_ONLY`, `DISK_ONLY` | 7.14 / 8.19 / 7.90 s |
| Memory fractions | 9 combinations of `memory.fraction` × `storageFraction` | 6.51 → 7.83 s |

**These spreads are within measurement noise.** Repeated runs of one identical configuration in the join experiment differed by up to 0.5 s, and every table above moves within roughly twice that. The defensible conclusion is *no measurable effect at this data scale* — not a ranking, and specifically not the tempting "more driver memory makes it slower".

Caveats, stated rather than buried:

- These three experiments ran **once per configuration**, unlike the join experiment. Their apparent ordering is not backed by repeated measurement.
- At 26 MB the working set fits comfortably in memory at every setting tested, so there is little headroom for these knobs to show an effect. Demonstrating where they *do* matter would need a substantially larger dataset.
- Caching came out slower than not caching, which is consistent with the workload: the table is read once and there is nothing to reuse, so `persist` only adds the cost of materialising it.

## A subtlety that invalidates this kind of benchmark

`spark.driver.memory` cannot be changed after the JVM starts. Setting it on a second `SparkSession` in the same process silently has no effect, and the experiment then measures the same configuration several times while appearing to vary it.

Every configuration here therefore runs in a **separate process with a fresh JVM**, with the candidate value injected through the `QUERIES_*` environment variables documented at the top of [`scripts/queries.py`](scripts/queries.py).

## Scripts

| Script | Role |
|---|---|
| [`scripts/write.py`](scripts/write.py) | Builds the query table using the fastest join configuration from the experiment below; also writes a version partitioned by the aggregation key |
| [`scripts/queries.py`](scripts/queries.py) | The two business queries, timed; reads its configuration from `QUERIES_*` env vars |
| [`scripts/performance/join_strategies.py`](scripts/performance/join_strategies.py) | Forces and verifies each join strategy, 3 runs + median |
| [`scripts/performance/storage_levels.py`](scripts/performance/storage_levels.py) | Persist levels, fresh process per level |
| [`scripts/performance/jvm_memory.py`](scripts/performance/jvm_memory.py) | Driver memory, fresh JVM per value |
| [`scripts/performance/memory_fractions.py`](scripts/performance/memory_fractions.py) | Memory fraction combinations |

## Data

Not committed. This module needs the cleaned tennis tables produced by [Study 2](../pipeline), placed at `data/cleaned/matches.parquet` and `data/cleaned/players.parquet`. Run `scripts/write.py` first to build the query table, then any of the performance scripts.
