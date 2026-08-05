# Study 1 — Storage format benchmark

Does the file format matter more than the query? On this workload, yes — by 3–5×.

TPC-H tables are generated at scale factors 0.5, 1 and 1.5, written in three variants (CSV, uncompressed Parquet, Snappy Parquet), and queried with three shapes. Every write, read and query is timed into a SQLite database and exported to Excel.

## Results

| Query | CSV | Parquet | Snappy Parquet |
|---|---|---|---|
| Distinct count on `l_partkey` | 10 s | 2 s | 2 s |
| Group and order on `lineitem` | 12 s | 5 s | 4 s |
| Join `lineitem`×`part`, group and order | 13 s | 4 s | 4 s |

*Scale factor 1.5. Reading `lineitem` alone: 19 s from CSV, under 1 s from Parquet.*

The gap grows with volume rather than staying constant — CSV group-and-order goes 4 → 6 → 12 s across the three scale factors while Parquet goes 1 → 2 → 4 s. Snappy compression costs nothing measurable in query time while shrinking the files, because the codec is splittable and the decompression is cheaper than the I/O it avoids.

Full timings: [`results/calculations.xlsx`](results/calculations.xlsx) · file metadata: [`results/files.xlsx`](results/files.xlsx) · charts: `results/*.png`

## Running it

No download is needed — the data is generated locally by DuckDB's `dbgen`.

```bash
python db_tables.py       # create the SQLite monitoring database
python generateTPCH.py    # generate TPC-H at 3 scale factors × 3 formats
python queries.py         # run and time the three query shapes
python plots.py           # render the charts
```

Scripts read and write under `~/task1/`, so the generated data never lands in the repository. Generation at scale factor 1.5 produces roughly 9 M `lineitem` rows per format; expect several GB of disk and a few minutes.
