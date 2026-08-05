"""
generateTPCH.py -- task1, part A
Generates the TPC-H database with DuckDB's dbgen for three scale factors
(0.5, 1, 1.5) and writes every table in three file formats:
  1. CSV (uncompressed)
  2. Parquet, uncompressed
  3. Parquet, compressed with snappy
Each write is timed. File metadata + write duration are recorded into the
'files' table of results/monitor.db, write timing is also recorded into the
'calculations' table (action='write'), and the full 'files' table is
exported to results/files.xlsx.
Run db_tables.py once before running this script.
"""
import os, time, shutil, sqlite3, duckdb
import pandas as pd
import findspark
findspark.init()
from pyspark.sql import SparkSession

# Paths
home_dir = os.path.expanduser('~')
task_dir = os.path.join(home_dir, 'task1')
data_dir = os.path.join(task_dir, 'data')
results_dir = os.path.join(task_dir, 'results')
os.makedirs(data_dir, exist_ok=True)

# Connect to the sqlite3 monitoring database: monitor.db
conn = sqlite3.connect(os.path.join(results_dir, 'monitor.db'))
cursor = conn.cursor()

# Spark session
spark = SparkSession.builder.appName("ex1").master('local[*]') \
    .config("spark.driver.memory", "4g").getOrCreate()

def write_df(df, file_path, compression=None):
    """Write a spark dataframe to csv/parquet, return the write duration in seconds."""
    file_type = os.path.basename(file_path).split('.')[-1]
    print(f"writing {os.path.basename(file_path)}")
    start = time.time()
    if file_type == 'parquet':
        df.write.option("compression", compression).parquet(file_path)
    elif file_type == 'csv':
        df.write.option("header", True).csv(file_path)
    duration = round(time.time() - start, 0)
    print(f'write duration: {duration}')
    os.system(f'du -sh {file_path}')
    return duration

def record(file, format, sf, compression, rows, columns, duration):
    """Insert write results into both monitoring tables."""
    conn.execute("INSERT INTO files VALUES (?, ?, ?, ?, ?, ?, ?)",
                 (file, format, str(sf), compression, rows, columns, duration))
    conn.execute("INSERT INTO calculations VALUES (?, ?, ?, ?, 'write', ?)",
                 (file, str(sf), format, compression, duration))
    conn.commit()

def generate_tpch(con, sf):
    """Generate the TPC-H tables for a given scale factor.
    Note: DuckDB's dbgen truncates fractional scale factors above 1
    (dbgen(sf=1.5) produces exactly the same data as sf=1), so a fractional
    sf > 1 is generated as the first of two chunks of a doubled scale factor
    (sf=1.5 -> first half of sf=3). The fixed-size tables nation and region
    are split between chunks in that mode, so they are rebuilt separately."""
    if sf > 1 and sf != int(sf):
        con.execute(f"CALL dbgen(sf={2 * sf}, children=2, step=0)")
        # Rebuild the fixed-size tables (nation: 25 rows, region: 5 rows)
        fix = duckdb.connect(database=':memory:')
        fix.execute("CALL dbgen(sf=0.01)")
        for t in ['nation', 'region']:
            tmp_fix = os.path.join(task_dir, f'fix_{t}.parquet')
            fix.execute(f"COPY {t} TO '{tmp_fix}' (FORMAT PARQUET)")
            con.execute(f"DELETE FROM {t}")
            con.execute(f"INSERT INTO {t} SELECT * FROM read_parquet('{tmp_fix}')")
            os.remove(tmp_fix)
        fix.close()
    else:
        con.execute(f"CALL dbgen(sf={sf})")

tables = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
sfs = [0.5, 1, 1.5]

for sf in sfs:
    print(f'===== Data for scale factor {sf} =====')
    # Build a directory for sf files
    sf_dir = os.path.join(data_dir, f'sf{sf}')
    if os.path.exists(sf_dir):
        shutil.rmtree(sf_dir)
    os.mkdir(sf_dir)
    # Generate tpch tables in a fresh in-memory duckdb database
    con = duckdb.connect(database=':memory:')
    print('tpch generation')
    start = time.time()
    generate_tpch(con, sf)
    print(f'generation time = {round(time.time() - start)}')
    print(con.execute("SHOW TABLES").fetchall())
    # Write generated tables to files
    tmp = os.path.join(task_dir, 'tmp.parquet')
    for table in tables:
        # Move table data to a spark dataframe (via a temporary parquet file)
        print(f'read {table}')
        con.execute(f"COPY {table} TO '{tmp}' (FORMAT PARQUET)")
        df_spark = spark.read.parquet(tmp)
        rows, columns = df_spark.count(), len(df_spark.columns)
        print(f'Table shape: {rows} rows, {columns} columns')
        # 1. Parquet, uncompressed
        format, compression = 'parquet', 'uncompressed'
        file = f"{compression}_{table}.{format}"
        duration = write_df(df_spark, os.path.join(sf_dir, file), compression)
        record(file, format, sf, compression, rows, columns, duration)
        # 2. Parquet, compressed (snappy)
        format, compression = 'parquet', 'snappy'
        file = f"{compression}_{table}.{format}"
        duration = write_df(df_spark, os.path.join(sf_dir, file), compression)
        record(file, format, sf, compression, rows, columns, duration)
        # 3. CSV (uncompressed)
        format, compression = 'csv', 'uncompressed'
        file = f"{compression}_{table}.{format}"
        duration = write_df(df_spark, os.path.join(sf_dir, file), compression)
        record(file, format, sf, compression, rows, columns, duration)
        # Free memory before the next table
        del df_spark
        con.execute(f"DROP TABLE IF EXISTS {table}")
        os.remove(tmp)
    con.close()
    print(f'scale factor {sf} done')

# Export the files table to results/files.xlsx
files = pd.read_sql_query("SELECT * FROM files", conn)
print(files)
files.to_excel(os.path.join(results_dir, 'files.xlsx'), index=False)
print('files.xlsx written to results')
conn.close()
spark.stop()
