"""
db_tables.py -- task1, part A
Builds the monitoring database (results/monitor.db) with two empty tables:
  files        - metadata and write timing for every data file produced
  calculations - timing of every measured action (write / read / queries)
Run this script once, before generateTPCH.py and queries.py.
"""
import os, sqlite3
import pandas as pd

# Paths (portable: resolves to /home/<user>/task1 on the VM, /content/task1 style in colab)
home_dir = os.path.expanduser('~')
task_dir = os.path.join(home_dir, 'task1')
results_dir = os.path.join(task_dir, 'results')
os.makedirs(results_dir, exist_ok=True)

# Create tables
create_table_statements = [
    """CREATE TABLE IF NOT EXISTS files (
            name TEXT NOT NULL,
            format TEXT NOT NULL,
            scale TEXT NOT NULL,
            compression TEXT NOT NULL,
            rows INT NOT NULL,
            columns INT NOT NULL,
            write_duration INT NOT NULL
        );""",
    """CREATE TABLE IF NOT EXISTS calculations(
            name TEXT NOT NULL,
            scale TEXT NOT NULL,
            format TEXT NOT NULL,
            compression TEXT NOT NULL,
            action TEXT NOT NULL,
            duration INT NOT NULL
        );"""
]

conn = sqlite3.connect(os.path.join(results_dir, 'monitor.db'))

# Delete tables (a clean start on every run)
drop_table_statements = ["""DROP TABLE IF EXISTS files""", """DROP TABLE IF EXISTS calculations"""]
for statement in drop_table_statements:
    conn.execute(statement)
    conn.commit()

# Create tables
for statement in create_table_statements:
    conn.execute(statement)
    conn.commit()

# Verify both tables exist and are empty
for table in ['files', 'calculations']:
    df = pd.read_sql_query(f"SELECT * FROM {table}", conn)
    print(f'table {table}: {len(df)} rows, columns: {list(df.columns)}')

conn.close()
print('monitor.db is ready')
