'''
Stages 4-7 - queries.py
Reads the query table, runs the two business queries (query1 - the 5
youngest Grand-Slam match winners, query2 - the 5 oldest) and measures the
TOTAL run time of both queries together, in seconds.

The constants below hold the PREFERRED configuration - the fastest option
found in each of the tuning stages (4: storage layout, 5: persist level,
6: JVM memory, 7: memory components) - so running this file as-is runs the
queries in the best configuration found in the report.
Each constant can be overridden through a QUERIES_* environment variable;
this is the hook the scripts/performance/* test scripts use to benchmark a
candidate value in a FRESH JVM (required for the driver-memory settings,
which cannot change after the JVM starts) without editing this file.
'''
import os, time, findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as F

# Paths (relative to the working directory, as required)
root = os.getcwd()
data_dir = os.path.join(root, "data")
results_dir = os.path.join(root, "results")

# Preferred configuration (stage winners); QUERIES_* variables override
TABLE = os.environ.get('QUERIES_TABLE', 'table.parquet')              # stage 4
PERSIST = os.environ.get('QUERIES_PERSIST', 'NONE')                   # stage 5
DRIVER_MEMORY = os.environ.get('QUERIES_DRIVER_MEMORY', '1g')         # stage 6
MEMORY_FRACTION = os.environ.get('QUERIES_MEMORY_FRACTION', '0.6')    # stage 7
STORAGE_FRACTION = os.environ.get('QUERIES_STORAGE_FRACTION', '0.5')  # stage 7

joined_table_path = os.path.join(data_dir, TABLE)

spark = SparkSession.builder.appName('part3')\
    .master('local[*]')\
    .config('spark.driver.memory', DRIVER_MEMORY)\
    .config('spark.memory.fraction', MEMORY_FRACTION)\
    .config('spark.memory.storageFraction', STORAGE_FRACTION)\
    .getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

start = time.perf_counter()

df = spark.read.parquet(joined_table_path)

# Grand-Slam matches with an engineered, plausible winner age
# (ages outside 14-60 stem from wrong source birth dates)
grand_slam = df.filter(F.col('tourney_level') == 'G')\
    .withColumn('winner_age',
                F.floor(F.col('tourney_date') / 10000) -
                F.floor(F.col('dob') / 10000))\
    .filter(F.col('winner_age').between(14, 60))

# query1 - the 5 youngest players to ever win a Grand-Slam match
query1 = grand_slam.groupby('player_name')\
    .agg(F.min('winner_age').alias('youngest_win_age'))\
    .sort('youngest_win_age', 'player_name').limit(5)

# Intermediate storage of the query table (stage 5; NONE = no persist)
if PERSIST != 'NONE':
    df.persist(storageLevel=getattr(StorageLevel, PERSIST))

query1.show()

# query2 - the 5 oldest players to ever win a Grand-Slam match
query2 = grand_slam.groupby('player_name')\
    .agg(F.max('winner_age').alias('oldest_win_age'))\
    .sort(F.desc('oldest_win_age'), 'player_name').limit(5)
query2.show()

runtime = round(time.perf_counter() - start, 2)
print(f'queries: table={TABLE} persist={PERSIST} driver_memory={DRIVER_MEMORY} '
      f'memory_fraction={MEMORY_FRACTION} storage_fraction={STORAGE_FRACTION}')
print(f'queries: total run time of query1 + query2: {runtime:.2f} seconds')
print(f'RUNTIME_SECONDS={runtime:.2f}')
