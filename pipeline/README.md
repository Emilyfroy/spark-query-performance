# Study 2 — ETL pipeline and business queries

A five-stage PySpark pipeline over two unrelated databases, ending in eight business queries. Each stage writes its output to its own layer and documents what it changed, so the reduction from raw to queryable is auditable rather than implicit.

```
data/raw → filter → data/staged → validate → data/cleaned → transform → data/transformed → query → results/
                      ↓                          ↓                           ↓
                 docs/tables.xlsx          docs/features.xlsx          docs/tables.xlsx
```

| Stage | What it does |
|---|---|
| [`filter.py`](stages/filter.py) | Keeps only the columns and records the queries need; records raw vs. filtered dimensions |
| [`count.py`](stages/count.py) | Data quality by variable type — null ratios, distinct counts, outlier ratios, duplicate counts |
| [`validate.py`](stages/validate.py) | De-duplication, type reduction, missing-value handling, outlier removal on measures |
| [`transform.py`](stages/transform.py) | Feature engineering; drops the source columns it replaces |
| [`query.py`](stages/query.py) | The eight business queries; each result written to `results/queryN.xlsx` |

## The queries

| # | Question | Shape |
|---|---|---|
| 1 | Top 5 revenue-generating products | single table, group by |
| 2 | 5 slowest states by average delivery time | 2-table join, engineered `delivery_days` |
| 3 | Top 5 revenue-generating product categories | 2-table join |
| 4 | Top 5 category × seller-state combinations | 3-table join |
| 5 | Top 5 players by career singles wins | single table, group by |
| 6 | Top 5 countries by Grand Slam wins | single table, filter + group by |
| 7 | 5 youngest Grand Slam match winners | 2-table join, engineered age |
| 8 | Winningest player per court surface, among ex-top-10 players | 3-table join + window function |

## Three decisions worth reading

**Singles vs doubles.** The tennis `matches` table interleaves singles rows with doubles rows (~2.8%), where each row type leaves the other's columns empty and several doubles columns carry shifted values and wrong types. Every query here is about individual players, so doubles rows and columns are dropped — and the size of that reduction is written to `docs/tables.xlsx` rather than left unstated.

**Outliers on measures only.** Outlier filtering applies to quantitative measures (price, freight) and explicitly not to identifiers or dates. An outlying id or date is not a measurement error; dropping those rows would bias the data rather than clean it.

**A consistency filter that single-table cleaning cannot catch.** A few historical tennis records carry birth dates that place a player's win before their birth. That is only visible after joining matches to players, so query 7 applies a documented plausibility bound on the engineered age.

## Data

Not committed. Download and convert to Parquet under `data/raw/`:

| Database | Source | Expected path |
|---|---|---|
| Olist | [Brazilian E-Commerce Public Dataset (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) | `data/raw/Olist/olist_*_dataset.parquet` |
| ATP tennis | [JeffSackmann/tennis_atp](https://github.com/JeffSackmann/tennis_atp) | `data/raw/tennis/{matches,players,rankings}.parquet` |

The exact file names each stage expects are listed in the `TABLES` dictionary at the top of [`stages/filter.py`](stages/filter.py).

## Running it

```bash
python build_directories.py   # create the data/ layer directories
python pipeline.py            # run all five stages in order
```

`pipeline.py` imports the stages in sequence, so a single run takes the raw tables all the way to the eight result files. Stages are also runnable individually and are safe to re-run — each clears its own previous rows from the documentation workbooks before writing.

Re-verified on PySpark 4.1.1 / Java 21 (newer than the 3.5.1 it was written against): all five stages complete and the eight query results reproduce the committed files exactly — 1,305 career wins for the top player, 13,542 Grand Slam wins for the top country, 801 hard-court wins for the top hard-court player.

Row counts through the pipeline, for reference:

| Table | Raw | Filtered | Cleaned | Transformed |
|---|---|---|---|---|
| Olist/order_items | 112,650 × 7 | 112,650 × 6 | 94,532 | 94,532 × 3 |
| Olist/orders | 99,441 × 8 | 96,470 × 5 | 96,470 | 96,470 × 2 |
| tennis/matches | 947,720 × 81 | 919,746 × 8 | 913,300 | 913,300 × 6 |
| tennis/players | 65,019 × 8 | 46,447 × 4 | 46,445 | 46,445 × 3 |
| tennis/rankings | 3,235,639 × 4 | 22,472 × 3 | 22,472 | 181 × 1 |

The `rankings` reduction is the largest — the queries only need the identity of players who ever reached the top 10, so 3.2 M ranking rows collapse to 181 players.
