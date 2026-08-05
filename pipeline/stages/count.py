'''
Stage 2 - count.py
Data quality measurements on the filtered (staged) tables, by variable type:
- StringType variables:  nulls ratio + distinct count
- Numeric variables:     nulls ratio + outliers ratio (mean +/- 1 std,
                         as in the course examples)
The measurements are written to docs/features.xlsx.
Duplicate records are counted and printed to the terminal.
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, NumericType
import openpyxl

# Paths
task_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
staged_dir = os.path.join(task_dir, 'data', 'staged')
features_xlsx = os.path.join(task_dir, 'docs', 'features.xlsx')

spark = SparkSession.builder.appName('part2').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

DBS = {'Olist': ['order_items', 'orders', 'customers', 'products', 'sellers'],
       'tennis': ['matches', 'players', 'rankings']}

# Number of standard deviations from the mean to consider as outlier
threshold = 1

rows = []
print('count: duplicated records per table')
for db, tables in DBS.items():
    for table in tables:
        df = spark.read.parquet(os.path.join(staged_dir, db, f'{table}.parquet'))
        records = df.count()

        # Duplicates count - printed to the terminal
        duplicates = records - df.dropDuplicates().count()
        print(f'  {db}/{table}: {duplicates} duplicated records of {records}')

        for field in df.schema.fields:
            col, data_type = field.name, field.dataType.simpleString()
            nulls = df.filter(F.col(col).isNull()).count()
            nulls_ratio = round(100 * nulls / records, 2)
            outliers_ratio, distinct_count = None, None
            if isinstance(field.dataType, StringType):
                distinct_count = df.agg(F.countDistinct(col)).collect()[0][0]
            elif isinstance(field.dataType, NumericType):
                mean = df.agg(F.avg(col)).collect()[0][0]
                std = df.agg(F.stddev(col)).collect()[0][0]
                width = threshold * (std or 0)
                outliers = df.filter((F.col(col) > mean + width) |
                                     (F.col(col) < mean - width)).count()
                outliers_ratio = round(100 * outliers / records, 2)
            rows.append([col, f'{db}/{table}', data_type, nulls_ratio,
                         outliers_ratio, distinct_count])

# Write measurements to docs/features.xlsx
wb = openpyxl.load_workbook(features_xlsx)
ws = wb.active
# Clear previous runs' rows (and the empty template rows) so the
# pipeline can be re-run safely
if ws.max_row > 1: ws.delete_rows(2, ws.max_row - 1)
for row in rows:
    ws.append(row)
wb.save(features_xlsx)
print('count: measurements documented in docs/features.xlsx')
