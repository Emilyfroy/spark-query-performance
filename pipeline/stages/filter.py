'''
Stage 1 - filter.py
Reads the tables required by the business queries (docs/queries.xlsx) from
data/raw, keeps only the columns and records the queries need, writes the
filtered tables to data/staged, and documents the raw vs. filtered
dimensions in docs/tables.xlsx.

DATA SCOPE DECISION (documented on purpose):
The tennis 'matches' table mixes SINGLES matches (winner_*/loser_* columns,
~97.2% of the rows) with DOUBLES matches (32 dedicated winner1/winner2/
loser1/loser2 columns, 26,399 rows = ~2.8%). In every singles row all the
doubles columns are empty and vice versa, and several doubles columns carry
corrupted/shifted values and wrong data types in the source. All of our
business queries address individual (singles) players, therefore -
following the instructions to keep only the columns and records required
for querying - we keep singles matches only (winner_id IS NOT NULL) and
drop the doubles columns entirely. We also drop corrupted rows whose
tourney_date is not a valid yyyymmdd value (e.g. 163). The size of this
reduction is documented in docs/tables.xlsx.
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import openpyxl

# Paths
task_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
raw_dir = os.path.join(task_dir, 'data', 'raw')
staged_dir = os.path.join(task_dir, 'data', 'staged')
tables_xlsx = os.path.join(task_dir, 'docs', 'tables.xlsx')

spark = SparkSession.builder.appName('part2').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

# Tables required by the queries: source file, columns to keep, record filter
TABLES = {
    'Olist': {
        'order_items': {
            'file': 'olist_order_items_dataset.parquet',
            'columns': ['order_id', 'order_item_id', 'product_id', 'seller_id',
                        'price', 'freight_value'],
            'filter': None},
        'orders': {
            'file': 'olist_orders_dataset.parquet',
            'columns': ['order_id', 'customer_id', 'order_status',
                        'order_purchase_timestamp', 'order_delivered_customer_date'],
            # Only delivered orders are relevant for delivery-time analysis
            'filter': lambda df: df.filter((F.col('order_status') == 'delivered') &
                                           F.col('order_delivered_customer_date').isNotNull())},
        'customers': {
            'file': 'olist_customers_dataset.parquet',
            'columns': ['customer_id', 'customer_state'],
            'filter': None},
        'products': {
            'file': 'olist_products_dataset.parquet',
            'columns': ['product_id', 'product_category_name'],
            'filter': None},
        'sellers': {
            'file': 'olist_sellers_dataset.parquet',
            'columns': ['seller_id', 'seller_state'],
            'filter': None},
    },
    'tennis': {
        'matches': {
            'file': 'matches.parquet',
            'columns': ['tourney_id', 'match_num', 'tourney_date', 'tourney_level',
                        'surface', 'winner_id', 'winner_name', 'winner_ioc'],
            # Singles matches only + valid yyyymmdd tourney_date (see header note)
            'filter': lambda df: df.filter(F.col('winner_id').isNotNull() &
                                           F.col('tourney_date').between(19000101, 20291231))},
        'players': {
            'file': 'players.parquet',
            'columns': ['player_id', 'name_first', 'name_last', 'dob'],
            # Birth date is required for the winners-age query
            'filter': lambda df: df.filter(F.col('dob').isNotNull())},
        'rankings': {
            'file': 'rankings.parquet',
            'columns': ['ranking_date', 'rank', 'player'],
            # Only top-10 ranking records are required (top-10 players query)
            'filter': lambda df: df.filter(F.col('rank') <= 10)},
    },
}

# Filter each table and collect raw vs. filtered dimensions
dimensions = []
for db, tables in TABLES.items():
    for table, spec in tables.items():
        df = spark.read.parquet(os.path.join(raw_dir, db, spec['file']))
        raw_records, raw_columns = df.count(), len(df.columns)
        df = df.select(spec['columns'])
        if spec['filter'] is not None: df = spec['filter'](df)
        records, columns = df.count(), len(df.columns)
        df.write.mode('overwrite').parquet(os.path.join(staged_dir, db, f'{table}.parquet'))
        percent = int(round(100 * (records * columns) / (raw_records * raw_columns)))
        dimensions.append([f'{db}/{table}', raw_records, raw_columns, records, columns, percent])
        print(f'filter: {db}/{table}: {raw_records}x{raw_columns} -> {records}x{columns} ({percent}%)')

# Document dimensions in docs/tables.xlsx
# (filtered dimensions are placed in the cleaned columns and are updated
#  again by the validate stage, as required by the instructions)
wb = openpyxl.load_workbook(tables_xlsx)
ws = wb.active
# Clear previous runs' rows so the pipeline can be re-run safely
if ws.max_row > 1: ws.delete_rows(2, ws.max_row - 1)
for row in dimensions:
    ws.append(row)
wb.save(tables_xlsx)
print('filter: dimensions documented in docs/tables.xlsx')
