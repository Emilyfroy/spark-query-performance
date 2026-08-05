'''
Stage 3 - write.py
Creates the query table out of the two base tables using the configuration
and commands that produced the FASTEST join in stage 2 (Broadcast Hash Join
of the small players table - see scripts/performance/join_strategies.py and
the report), and writes it to the data directory twice:
  * data/table.parquet             - the plain query table
  * data/partitioned_table.parquet - the same table, split into partitions
                                     by the aggregation (groupBy) key

Partition-column decision (stage 3 requirement):
The two business queries aggregate the joined table by a single key -
player_name - so the split is made BY PARTITIONS on the groupBy key
player_name, giving every player a dedicated partition directory that can
be located without reading the rest of the table. The table is
repartition()-ed by the same column first, so every partition value is
written by a single task (without this, each of the shuffle tasks writes a
file for every player it sees, exploding the file count). The alternative
key columns are equivalent (winner_id/player_id, the join key, maps 1:1 to
player_name) or not keys at all. Note that player_name is a HIGH-CARDINALITY
key (18,535 distinct players -> 18,535 partition directories); the price of
this choice is measured in stage 4 and discussed in the report.
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

# Paths (relative to the working directory, as required)
root = os.getcwd()
data_dir = os.path.join(root, "data")
results_dir = os.path.join(root, "results")
cleaned_dir = os.path.join(data_dir, "cleaned")

# Configuration copied from the fastest strategy in join_strategies.py
spark = SparkSession.builder.appName('part3')\
    .master('local[*]')\
    .config('spark.sql.adaptive.enabled', 'false')\
    .config('spark.sql.autoBroadcastJoinThreshold', '10485760')\
    .config('spark.sql.join.preferSortMergeJoin', 'true')\
    .getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

matches = spark.read.parquet(os.path.join(cleaned_dir, 'matches.parquet'))
players = spark.read.parquet(os.path.join(cleaned_dir, 'players.parquet'))

# The join commands copied from the fastest strategy (BROADCAST hint on the
# small players table), keeping the columns the business queries use and
# engineering the aggregation key player_name
joined = matches.join(players.hint('broadcast'),
                      matches.winner_id == players.player_id)\
    .select('tourney_level', 'tourney_date', 'dob',
            F.concat_ws(' ', 'name_first', 'name_last').alias('player_name'))

# 1. The plain query table
joined.write.mode('overwrite')\
    .parquet(os.path.join(data_dir, 'table.parquet'))
print('write: table.parquet written')

# 2. The partitioned query table, split by the aggregation key
joined.repartition('player_name')\
    .write.mode('overwrite').partitionBy('player_name')\
    .parquet(os.path.join(data_dir, 'partitioned_table.parquet'))
print('write: partitioned_table.parquet written')
