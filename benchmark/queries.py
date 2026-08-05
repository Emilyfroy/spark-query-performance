"""
queries.py -- task1, part A
Runs and times three analytical queries on the TPC-H tables, for every
combination of scale factor (0.5, 1, 1.5) and file variant
(csv / uncompressed parquet / snappy parquet):
  groupOrder    - group and order on a single table (lineitem)
  joinGroupOrder- join of the fact table (lineitem) to a dimension (part),
                  then group and order. Tables are joined from the SAME format.
  countDistinct - count of distinct values in an id column (l_partkey)
File read times are measured as well (action='read').
All timings are written to the 'calculations' table of results/monitor.db and
exported to results/calculations.xlsx.
Run db_tables.py and generateTPCH.py before running this script.
"""
import os, time, sqlite3
import pandas as pd
import findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct, mean, desc

# Paths
home_dir = os.path.expanduser('~')
task_dir = os.path.join(home_dir, 'task1')
data_dir = os.path.join(task_dir, 'data')
results_dir = os.path.join(task_dir, 'results')

# Connect to the sqlite3 monitoring database: monitor.db
conn = sqlite3.connect(os.path.join(results_dir, 'monitor.db'))
cursor = conn.cursor()

# Spark session
spark = SparkSession.builder.appName("ex1").master('local[*]') \
    .config("spark.driver.memory", "4g").getOrCreate()

def record(name, sf, format, compression, action, duration):
    """Insert one timing result into the calculations table."""
    conn.execute("INSERT INTO calculations VALUES (?, ?, ?, ?, ?, ?)",
                 (name, str(sf), format, compression, action, duration))
    conn.commit()

def timed_read(file_path, format):
    """Read a file into a spark dataframe and return (df, read duration).
    count() forces spark to actually read the data (lazy evaluation)."""
    start = time.time()
    if format == 'parquet':
        df = spark.read.parquet(file_path)
    else:  # csv
        df = spark.read.option("header", True).option("inferSchema", True).csv(file_path)
    df.count()
    return df, round(time.time() - start, 0)

sfs = [0.5, 1, 1.5]
variants = [('parquet', 'uncompressed'), ('parquet', 'snappy'), ('csv', 'uncompressed')]

for sf in sfs:
    sf_dir = os.path.join(data_dir, f'sf{sf}')
    for format, compression in variants:
        print(f'===== sf={sf}, {compression} {format} =====')
        lineitem_file = f'{compression}_lineitem.{format}'
        part_file = f'{compression}_part.{format}'

        # Timed read of the two tables used by the queries
        lineitem_df, duration = timed_read(os.path.join(sf_dir, lineitem_file), format)
        print(f'read {lineitem_file}: {duration}')
        record(lineitem_file, sf, format, compression, 'read', duration)
        part_df, duration = timed_read(os.path.join(sf_dir, part_file), format)
        print(f'read {part_file}: {duration}')
        record(part_file, sf, format, compression, 'read', duration)

        # Query 1: groupOrder
        # Identify the key of the leading part, in terms of average quantity
        start = time.time()
        calculation = lineitem_df.groupBy("l_partkey").agg(mean("l_quantity").alias("avg_quantity")) \
            .orderBy(desc("avg_quantity")).limit(1)
        result = calculation.collect()[0][0]
        duration = round(time.time() - start, 0)
        print(f'The key of the leading part by average quantity is {result}')
        print(f'groupOrder duration: {duration}')
        record(lineitem_file, sf, format, compression, 'groupOrder', duration)

        # Query 2: joinGroupOrder (both tables from the same format)
        # Identify the name of the leading part, in terms of average quantity
        start = time.time()
        calculation = part_df.join(lineitem_df, part_df.p_partkey == lineitem_df.l_partkey) \
            .groupBy(part_df.p_name) \
            .agg(mean(lineitem_df.l_quantity)) \
            .orderBy(desc(mean(lineitem_df.l_quantity))).limit(1)
        result = calculation.collect()[0][0]
        duration = round(time.time() - start, 0)
        print(f'The name of the leading part by average quantity is {result}')
        print(f'joinGroupOrder duration: {duration}')
        record(lineitem_file, sf, format, compression, 'joinGroupOrder', duration)

        # Query 3: countDistinct
        # Count distinct values in column l_partkey of lineitem
        start = time.time()
        calculation = lineitem_df.agg(countDistinct(lineitem_df.l_partkey))
        result = calculation.collect()[0][0]
        duration = round(time.time() - start, 0)
        print(f'column l_partkey of {lineitem_file} contains {result} parts')
        print(f'countDistinct duration: {duration}')
        record(lineitem_file, sf, format, compression, 'countDistinct', duration)

# Export the calculations table to results/calculations.xlsx
calculations = pd.read_sql_query("SELECT * FROM calculations", conn)
print(calculations)
calculations.to_excel(os.path.join(results_dir, 'calculations.xlsx'), index=False)
print('calculations.xlsx written to results')
conn.close()
spark.stop()
