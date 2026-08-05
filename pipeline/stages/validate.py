'''
Stage 3 - validate.py
Validation and cleaning of the staged tables:
1. Duplicate records removal.
2. Data type reduction to lower the memory requirements of the processing:
   - Integer-valued columns:  LongType -> IntegerType -> ShortType
     (the smallest type that safely fits the column's min/max values).
     This includes id/date columns that are stored as doubles in the
     tennis source although their values are whole numbers.
   - Decimal columns:         DoubleType -> FloatType
   The resulting types are updated in docs/features.xlsx.
3. Missing values: qualitative (string) variable -> record removal;
   quantitative variable -> mean imputation.
4. Outlier removal (mean +/- 1 std, as in the course examples) on the
   quantitative MEASURE columns only. Identifier and date columns are
   excluded on purpose: an "outlying" id or date is not a measurement
   error, and removing such records would bias the data.
5. The cleaned tables are written to data/cleaned and their dimensions
   are updated in docs/tables.xlsx (cleaned columns).
'''
import os, findspark
findspark.init()
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import (StringType, NumericType, LongType, IntegerType,
                               ShortType, DoubleType, FloatType)
import openpyxl

# Paths
task_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
staged_dir = os.path.join(task_dir, 'data', 'staged')
cleaned_dir = os.path.join(task_dir, 'data', 'cleaned')
docs_dir = os.path.join(task_dir, 'docs')

spark = SparkSession.builder.appName('part2').master('local[*]').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')

DBS = {'Olist': ['order_items', 'orders', 'customers', 'products', 'sellers'],
       'tennis': ['matches', 'players', 'rankings']}

# Integer-valued numeric columns stored as doubles in the source
INT_VALUED_DOUBLES = {'matches': ['tourney_date', 'winner_id'], 'players': ['dob']}
# Quantitative measure columns for outlier removal (ids/dates excluded)
MEASURES = {'order_items': ['price', 'freight_value']}

# Number of standard deviations from the mean to consider as outlier
threshold = 1

new_types, dimensions = {}, {}
for db, tables in DBS.items():
    for table in tables:
        df = spark.read.parquet(os.path.join(staged_dir, db, f'{table}.parquet'))

        # 1. Duplicates removal
        df = df.dropDuplicates()

        # 2. Data types reduction
        for field in df.schema.fields:
            col = field.name
            int_like = isinstance(field.dataType, LongType) or \
                       col in INT_VALUED_DOUBLES.get(table, [])
            if int_like:
                low, high = df.agg(F.min(col), F.max(col)).collect()[0]
                if -32768 <= low and high <= 32767: new_type = ShortType()
                elif -2147483648 <= low and high <= 2147483647: new_type = IntegerType()
                else: new_type = LongType()
                df = df.withColumn(col, F.col(col).cast(new_type))
            elif isinstance(field.dataType, DoubleType):
                df = df.withColumn(col, F.col(col).cast(FloatType()))
            new_types[(f'{db}/{table}', col)] = df.schema[col].dataType.simpleString()

        # 3. Missing values: drop records for qualitative variables,
        #    mean imputation for quantitative variables
        string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
        numeric_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, NumericType)]
        if string_cols: df = df.na.drop(subset=string_cols)
        if numeric_cols:
            means = df.agg(*[F.avg(c).alias(c) for c in numeric_cols]).collect()[0].asDict()
            fills = {c: m for c, m in means.items() if m is not None}
            if fills: df = df.fillna(fills)

        # 4. Outlier removal on the measure columns
        for col in MEASURES.get(table, []):
            mean = df.agg(F.avg(col)).collect()[0][0]
            std = df.agg(F.stddev(col)).collect()[0][0]
            width = threshold * std
            df = df.filter((F.col(col) >= mean - width) & (F.col(col) <= mean + width))

        # 5. Write the cleaned table
        df.write.mode('overwrite').parquet(os.path.join(cleaned_dir, db, f'{table}.parquet'))
        dimensions[f'{db}/{table}'] = (df.count(), len(df.columns))
        print(f'validate: {db}/{table}: cleaned to {dimensions[f"{db}/{table}"][0]} records')

# Update the reduced data types in docs/features.xlsx
wb = openpyxl.load_workbook(os.path.join(docs_dir, 'features.xlsx'))
ws = wb.active
for row in ws.iter_rows(min_row=2):
    key = (row[1].value, row[0].value)  # (table, feature)
    if key in new_types: row[2].value = new_types[key]
wb.save(os.path.join(docs_dir, 'features.xlsx'))

# Update cleaned dimensions and reduction percent in docs/tables.xlsx
wb = openpyxl.load_workbook(os.path.join(docs_dir, 'tables.xlsx'))
ws = wb.active
for row in ws.iter_rows(min_row=2):
    table = row[0].value
    if table in dimensions:
        records, columns = dimensions[table]
        raw_records, raw_columns = row[1].value, row[2].value
        row[3].value, row[4].value = records, columns
        row[5].value = int(round(100 * (records * columns) / (raw_records * raw_columns)))
wb.save(os.path.join(docs_dir, 'tables.xlsx'))
print('validate: types and cleaned dimensions documented in docs')
