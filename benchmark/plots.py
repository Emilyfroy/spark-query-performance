"""
plots.py -- task1, part A
Builds four grouped barplots from the timing results in results/monitor.db:
  write.png          - total write duration by scale factor and file variant
  groupOrder.png     - groupOrder query duration
  joinGroupOrder.png - joinGroupOrder query duration
  countDistinct.png  - countDistinct query duration
Each plot: x axis = scale factor, bar groups = file variant
(csv / parquet uncompressed / parquet snappy), y axis = duration in seconds.
The plots are saved as png files in the results directory.
Run db_tables.py, generateTPCH.py and queries.py before running this script.
"""
import os, sqlite3
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns

# Paths
home_dir = os.path.expanduser('~')
task_dir = os.path.join(home_dir, 'task1')
results_dir = os.path.join(task_dir, 'results')

# Read the calculations table from the monitoring database
conn = sqlite3.connect(os.path.join(results_dir, 'monitor.db'))
calculations = pd.read_sql_query("SELECT * FROM calculations", conn)
conn.close()

# A readable label for each format + compression combination
calculations['variant'] = calculations['format'] + ' (' + calculations['compression'] + ')'
variant_order = ['csv (uncompressed)', 'parquet (uncompressed)', 'parquet (snappy)']
scale_order = sorted(calculations['scale'].unique(), key=float)

sns.set_theme(style='whitegrid')

def grouped_barplot(df, title, ylabel, out_file):
    """Draw a grouped barplot of duration by scale factor and file variant."""
    plt.figure(figsize=(8, 5))
    ax = sns.barplot(data=df, x='scale', y='duration', hue='variant',
                     order=scale_order, hue_order=variant_order,
                     estimator='sum', errorbar=None)
    ax.set_title(title)
    ax.set_xlabel('Scale factor')
    ax.set_ylabel(ylabel)
    ax.legend(title='File variant')
    for container in ax.containers:
        ax.bar_label(container, fmt='%.0f', fontsize=8)
    plt.tight_layout()
    plt.savefig(os.path.join(results_dir, out_file))
    plt.close()
    print(f'saved {out_file}')

# Plot 1: write durations (total across all 8 TPC-H tables)
writes = calculations[calculations['action'] == 'write']
grouped_barplot(writes, 'Write duration by scale factor and format',
                'Total write duration (seconds)', 'write.png')

# Plots 2-4: the three timed queries
for query in ['groupOrder', 'joinGroupOrder', 'countDistinct']:
    df = calculations[calculations['action'] == query]
    grouped_barplot(df, f'{query} query duration by scale factor and format',
                    f'{query} duration (seconds)', f'{query}.png')

print('all plots written to results')
