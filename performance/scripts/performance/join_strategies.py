'''
Stage 2 - join_strategies.py
Joins the two base tables (tennis matches + players, copied as-is from the
course databases to data/cleaned) with each of the three common join
strategies - Sort Merge Join, Broadcast (Hash) Join and Shuffle Hash Join -
and measures the total run time of the two business queries (query1+query2,
timed together) under each forced strategy.

Forcing a strategy combines SparkSession/SQL configuration with a join hint
placed on the SMALLER table (players, ~1.3Mb vs matches ~26Mb):
  * sort_merge   : autoBroadcastJoinThreshold=-1 (no automatic broadcast),
                   preferSortMergeJoin=true  + MERGE hint
  * broadcast    : BROADCAST hint on players (fits easily in memory)
  * shuffle_hash : autoBroadcastJoinThreshold=-1,
                   preferSortMergeJoin=false + SHUFFLE_HASH hint on players
Adaptive Query Execution is disabled so the runtime cannot override the
forced strategy, and the physical plan of each run is saved to
results/join_plans.txt to verify the join operator that was actually used.
Timing methodology: one untimed warm-up pass equalizes the OS file cache,
then every strategy is measured 3 times and the median is reported.
'''
import os, time, statistics, io, contextlib, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import openpyxl

# Paths (relative to the working directory, as required)
root = os.getcwd()
data_dir = os.path.join(root, "data")
results_dir = os.path.join(root, "results")
cleaned_dir = os.path.join(data_dir, "cleaned")

REPS = 3

spark = SparkSession.builder.appName('part3')\
    .master('local[*]')\
    .config('spark.sql.adaptive.enabled', 'false')\
    .getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

# --- base tables + size documentation (Mb on disk) ---------------------------
def size_mb(path):
    return round(os.path.getsize(path) / 1024 ** 2, 2)

matches_path = os.path.join(cleaned_dir, 'matches.parquet')
players_path = os.path.join(cleaned_dir, 'players.parquet')
matches = spark.read.parquet(matches_path)
players = spark.read.parquet(players_path)
print(f'matches: {matches.count()} records x {len(matches.columns)} columns, '
      f'{size_mb(matches_path)} Mb on disk')
print(f'players: {players.count()} records x {len(players.columns)} columns, '
      f'{size_mb(players_path)} Mb on disk')


def joined_table(hint=None):
    ''' Joins the base tables (hint, when given, is placed on the smaller
        players table) and keeps the columns the business queries use. '''
    right = players.hint(hint) if hint else players
    return matches.join(right, matches.winner_id == right.player_id)\
                  .select('tourney_level', 'tourney_date', 'dob',
                          'name_first', 'name_last')


def build_queries(df):
    ''' The two business queries (stage 1):
        query1 - the 5 youngest players to ever win a Grand Slam match
        query2 - the 5 oldest   players to ever win a Grand Slam match
        winner_age is engineered from the tournament date and the birth date;
        ages outside 14-60 (impossible values caused by wrong source birth
        dates) are filtered out. '''
    df = df.filter(F.col('tourney_level') == 'G')\
           .withColumn('winner_age',
                       F.floor(F.col('tourney_date') / 10000) -
                       F.floor(F.col('dob') / 10000))\
           .filter(F.col('winner_age').between(14, 60))\
           .withColumn('player_name', F.concat_ws(' ', 'name_first', 'name_last'))
    query1 = df.groupby('player_name')\
               .agg(F.min('winner_age').alias('youngest_win_age'))\
               .sort('youngest_win_age', 'player_name').limit(5)
    query2 = df.groupby('player_name')\
               .agg(F.max('winner_age').alias('oldest_win_age'))\
               .sort(F.desc('oldest_win_age'), 'player_name').limit(5)
    return query1, query2


STRATEGIES = {
    'sort_merge':   {'confs': {'spark.sql.autoBroadcastJoinThreshold': '-1',
                               'spark.sql.join.preferSortMergeJoin': 'true'},
                     'hint': 'merge'},
    'broadcast':    {'confs': {'spark.sql.autoBroadcastJoinThreshold': '10485760',
                               'spark.sql.join.preferSortMergeJoin': 'true'},
                     'hint': 'broadcast'},
    'shuffle_hash': {'confs': {'spark.sql.autoBroadcastJoinThreshold': '-1',
                               'spark.sql.join.preferSortMergeJoin': 'false'},
                     'hint': 'shuffle_hash'},
}

# Warm-up (untimed): first read pays one-time file cache costs
q1, q2 = build_queries(joined_table())
q1.collect(); q2.collect()

# First five rows of the joined table (stage 2 requirement)
print('\nFirst 5 rows of the joined table:')
joined_table().show(5)

plans, rows = [], []
for name, spec in STRATEGIES.items():
    for conf, value in spec['confs'].items():
        spark.conf.set(conf, value)

    # Verify the forced strategy in the physical plan
    query1, query2 = build_queries(joined_table(spec['hint']))
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        query1.explain()
    plan = buffer.getvalue()
    join_operator = [line.strip() for line in plan.splitlines()
                     if 'Join' in line][0]
    plans.append(f'=== {name} ===\n{plan}')
    print(f'\n{name}: {join_operator}')

    # Timed runs: both queries together
    times = []
    for _ in range(REPS):
        start = time.perf_counter()
        query1.show()
        query2.show()
        times.append(round(time.perf_counter() - start, 2))
    median = round(statistics.median(times), 2)
    rows.append([name, join_operator, *times, median])
    print(f'{name}: runs {times} -> median {median} s')

# Document plans and timings in results/
os.makedirs(results_dir, exist_ok=True)
with open(os.path.join(results_dir, 'join_plans.txt'), 'w') as f:
    f.write('\n'.join(plans))
wb = openpyxl.Workbook()
ws = wb.active
ws.append(['strategy', 'physical operator',
           *[f'run{i + 1} (s)' for i in range(REPS)], 'median (s)'])
for row in rows:
    ws.append(row)
wb.save(os.path.join(results_dir, 'join_strategies.xlsx'))
print('\njoin_strategies: timings saved to results/join_strategies.xlsx')
