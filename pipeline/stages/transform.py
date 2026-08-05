'''
Stage 4 - transform.py
Feature engineering on the cleaned tables:
- item_total     (order_items) = price + freight_value  - total item cost
- delivery_days  (orders)      = delivered date - purchase date
- tourney_year   (matches)     = tourney_date yyyymmdd -> yyyy
- player_name    (players)     = name_first + ' ' + name_last
- birth_year     (players)     = dob yyyymmdd -> yyyy
Columns that are no longer required by the queries (including the source
columns of the engineered features) are dropped, the tables are written to
data/transformed, and their dimensions are updated in docs/tables.xlsx.
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType
import openpyxl

# Paths
task_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
cleaned_dir = os.path.join(task_dir, 'data', 'cleaned')
transformed_dir = os.path.join(task_dir, 'data', 'transformed')
tables_xlsx = os.path.join(task_dir, 'docs', 'tables.xlsx')

spark = SparkSession.builder.appName('part2').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')


def transform_order_items(df):
    # Total item cost; price and freight_value are not queried directly
    return df.withColumn('item_total', F.round(F.col('price') + F.col('freight_value'), 2))\
             .select('product_id', 'seller_id', 'item_total')

def transform_orders(df):
    # Days from purchase to delivery; source timestamps are dropped
    return df.withColumn('delivery_days',
                         F.datediff(F.to_date('order_delivered_customer_date'),
                                    F.to_date('order_purchase_timestamp'))\
                          .cast(ShortType()))\
             .select('customer_id', 'delivery_days')

def transform_matches(df):
    # Tournament year out of the yyyymmdd date; dedup keys are not queried
    return df.withColumn('tourney_year', (F.col('tourney_date') / 10000).cast(ShortType()))\
             .select('tourney_year', 'tourney_level', 'surface',
                     'winner_id', 'winner_name', 'winner_ioc')

def transform_players(df):
    # Full player name and birth year out of the yyyymmdd birth date
    return df.withColumn('player_name', F.concat_ws(' ', 'name_first', 'name_last'))\
             .withColumn('birth_year', (F.col('dob') / 10000).cast(ShortType()))\
             .select('player_id', 'player_name', 'birth_year')

def transform_rankings(df):
    # The queries only need the identity of players that ever ranked top-10
    return df.select('player').dropDuplicates()

TRANSFORMS = {
    'Olist': {'order_items': transform_order_items, 'orders': transform_orders,
              'customers': None, 'products': None, 'sellers': None},
    'tennis': {'matches': transform_matches, 'players': transform_players,
               'rankings': transform_rankings},
}

dimensions = {}
for db, tables in TRANSFORMS.items():
    for table, transform in tables.items():
        df = spark.read.parquet(os.path.join(cleaned_dir, db, f'{table}.parquet'))
        if transform is not None: df = transform(df)
        df.write.mode('overwrite').parquet(os.path.join(transformed_dir, db, f'{table}.parquet'))
        dimensions[f'{db}/{table}'] = (df.count(), len(df.columns))
        print(f'transform: {db}/{table}: {dimensions[f"{db}/{table}"]}')

# Update transformed dimensions and reduction percent in docs/tables.xlsx
wb = openpyxl.load_workbook(tables_xlsx)
ws = wb.active
for row in ws.iter_rows(min_row=2):
    table = row[0].value
    if table in dimensions:
        records, columns = dimensions[table]
        cleaned_records, cleaned_columns = row[3].value, row[4].value
        row[6].value, row[7].value = records, columns
        row[8].value = int(round(100 * (records * columns) /
                                 (cleaned_records * cleaned_columns)))
wb.save(tables_xlsx)
print('transform: transformed dimensions documented in docs/tables.xlsx')
