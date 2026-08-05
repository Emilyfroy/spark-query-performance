'''
Stage 6 - jvm_memory.py
Measures the effect of the memory allocated to the JVM (spark.driver.memory,
the only memory pool in local mode, where the driver and the executors share
a single JVM) on the total run time of the two business queries.
Four equally-spaced values are tested in the chosen range 1-4Gb: 1g is the
Spark default, and 4g is the largest heap that comfortably fits the 7Gb of
RAM of the benchmark machine.
spark.driver.memory CANNOT change after the JVM starts, therefore every
value is measured in a SEPARATE PROCESS (a fresh JVM), injected through the
QUERIES_DRIVER_MEMORY environment variable documented in queries.py.
The measured times are documented in a scatter plot
(results/jvm_memory.png) and in results/jvm_memory.xlsx.
'''
import os, re, subprocess, sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import openpyxl

# Paths (relative to the working directory, as required)
root = os.getcwd()
data_dir = os.path.join(root, "data")
results_dir = os.path.join(root, "results")

VALUES = ['1g', '2g', '3g', '4g']  # equally spaced over the 1-4Gb range


def run_queries(overrides):
    ''' Runs queries.py in a fresh process with the given QUERIES_*
        overrides and returns the reported total run time in seconds. '''
    result = subprocess.run(
        [sys.executable, os.path.join(root, 'scripts', 'queries.py')],
        env={**os.environ, **overrides}, cwd=root,
        capture_output=True, text=True)
    match = re.search(r'RUNTIME_SECONDS=([\d.]+)', result.stdout)
    if match is None:
        raise RuntimeError(f'queries.py failed:\n{result.stdout}\n{result.stderr}')
    return float(match.group(1))


times = {}
for value in VALUES:
    times[value] = run_queries({'QUERIES_DRIVER_MEMORY': value})
    print(f'jvm_memory: spark.driver.memory={value}: {times[value]:.2f} seconds')

# Scatter plot: run time vs. JVM memory allocation
gb = [int(v[:-1]) for v in VALUES]
seconds = [times[v] for v in VALUES]
plt.figure(figsize=(7, 5))
plt.scatter(gb, seconds, s=90, color='tab:blue', zorder=3)
for x, y in zip(gb, seconds):
    plt.annotate(f'{y:.2f}', (x, y), textcoords='offset points',
                 xytext=(0, 10), ha='center')
plt.xticks(gb, [f'{g}g' for g in gb])
plt.xlabel('spark.driver.memory (JVM memory allocation)')
plt.ylabel('query1 + query2 run time (seconds)')
plt.title('Query run time vs. JVM memory allocation')
plt.grid(alpha=0.3, zorder=0)
plt.tight_layout()
plt.savefig(os.path.join(results_dir, 'jvm_memory.png'), dpi=150)
print('jvm_memory: scatter plot saved to results/jvm_memory.png')

# Document the timings in results/
wb = openpyxl.Workbook()
ws = wb.active
ws.append(['spark.driver.memory', 'run time (s)'])
for value, secs in times.items():
    ws.append([value, secs])
wb.save(os.path.join(results_dir, 'jvm_memory.xlsx'))
print('jvm_memory: timings saved to results/jvm_memory.xlsx')
