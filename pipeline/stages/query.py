'''
Stage 5 - query.py
Runs the 8 business queries documented in docs/queries.xlsx on the
transformed tables. Each query is read into a data frame named query<id>
and its result (top/bottom 5 values) is written to results/query<id>.xlsx.
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# Paths
task_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
transformed_dir = os.path.join(task_dir, 'data', 'transformed')
results_dir = os.path.join(task_dir, 'results')

spark = SparkSession.builder.appName('part2').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

read = lambda db, table: spark.read.parquet(os.path.join(transformed_dir, db, f'{table}.parquet'))

# Olist tables
order_items = read('Olist', 'order_items')
orders = read('Olist', 'orders')
customers = read('Olist', 'customers')
products = read('Olist', 'products')
sellers = read('Olist', 'sellers')
# tennis tables
matches = read('tennis', 'matches')
players = read('tennis', 'players')
rankings = read('tennis', 'rankings')


def save(df, qid):
    path = os.path.join(results_dir, f'query{qid}.xlsx')
    df.toPandas().to_excel(path, index=False)
    print(f'\nquery{qid} -> results/query{qid}.xlsx')
    df.show()


''' Query 1 (Olist, single table, group by):
    Top 5 revenue generating products (revenue = total item cost) '''
query1 = order_items.groupby('product_id').agg(F.sum('item_total').alias('tmp'))\
    .withColumn('revenue', F.round(F.col('tmp'), 2)).drop('tmp')\
    .sort(F.desc('revenue')).limit(5)
save(query1, 1)

''' Query 2 (Olist, orders + customers, engineered delivery_days):
    5 slowest customer states by average delivery time of delivered orders '''
query2 = orders.join(customers, orders.customer_id == customers.customer_id)\
    .groupby('customer_state').agg(F.avg('delivery_days').alias('tmp'))\
    .withColumn('avg_delivery_days', F.round(F.col('tmp'), 2)).drop('tmp')\
    .sort(F.desc('avg_delivery_days')).limit(5)
save(query2, 2)

''' Query 3 (Olist, order_items + products):
    Top 5 revenue generating product categories '''
query3 = order_items.join(products, order_items.product_id == products.product_id)\
    .groupby('product_category_name').agg(F.sum('item_total').alias('tmp'))\
    .withColumn('revenue', F.round(F.col('tmp'), 2)).drop('tmp')\
    .sort(F.desc('revenue')).limit(5)
save(query3, 3)

''' Query 4 (Olist, order_items + products + sellers):
    Top 5 category x seller-state combinations by revenue '''
query4 = order_items\
    .join(products, order_items.product_id == products.product_id)\
    .join(sellers, order_items.seller_id == sellers.seller_id)\
    .groupby('product_category_name', 'seller_state')\
    .agg(F.sum('item_total').alias('tmp'))\
    .withColumn('revenue', F.round(F.col('tmp'), 2)).drop('tmp')\
    .sort(F.desc('revenue')).limit(5)
save(query4, 4)

''' Query 5 (tennis, single table, group by):
    Top 5 players by career singles match wins '''
query5 = matches.groupby('winner_name').agg(F.count('*').alias('wins'))\
    .sort(F.desc('wins')).limit(5)
save(query5, 5)

''' Query 6 (tennis, single table, group by):
    Top 5 countries by Grand Slam singles match wins '''
query6 = matches.filter(matches.tourney_level == 'G')\
    .groupby('winner_ioc').agg(F.count('*').alias('grand_slam_wins'))\
    .sort(F.desc('grand_slam_wins')).limit(5)
save(query6, 6)

''' Query 7 (tennis, matches + players, engineered winner age):
    5 youngest players to ever win a Grand Slam singles match.
    A small number of historical source records carry a wrong birth date
    (e.g. players born "after" matches they won), so the engineered age is
    kept only when plausible (14 or older) - a documented consistency
    filter that cannot be detected by single-table cleaning. '''
query7 = matches.filter(matches.tourney_level == 'G')\
    .join(players, matches.winner_id == players.player_id)\
    .withColumn('winner_age', F.col('tourney_year') - F.col('birth_year'))\
    .filter(F.col('winner_age') >= 14)\
    .groupby('player_name').agg(F.min('winner_age').alias('youngest_win_age'))\
    .sort('youngest_win_age', 'player_name').limit(5)
save(query7, 7)

''' Query 8 (tennis, matches + players + rankings, window):
    The winningest player on each court surface, among players that were
    ever ranked in the ATP top-10 (top 5 surfaces by that player's wins) '''
query8 = matches\
    .join(rankings, matches.winner_id == rankings.player)\
    .join(players, matches.winner_id == players.player_id)\
    .groupby('surface', 'player_name').agg(F.count('*').alias('wins'))\
    .withColumn('surface_rank',
                F.rank().over(Window.partitionBy('surface').orderBy(F.desc('wins'))))\
    .filter(F.col('surface_rank') == 1).drop('surface_rank')\
    .sort(F.desc('wins')).limit(5)
save(query8, 8)
