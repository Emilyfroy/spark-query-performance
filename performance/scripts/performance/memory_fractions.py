'''
Stage 7 - memory_fractions.py
Measures the COMBINED effect of the memory allocated to the Spark processes
(spark.memory.fraction - the share of the JVM heap that Spark manages for
execution + storage) and of the relative share reserved for cached/storage
data inside it (spark.memory.storageFraction; the complement,
executionFraction = 1 - storageFraction, serves the computations).
The full 3x3 grid is measured: memory.fraction in {0.6, 0.7, 0.8} x
storageFraction in {0.4, 0.5, 0.6} - nine runs, each in a SEPARATE PROCESS
(fresh JVM; the memory configuration must be fixed before the JVM starts),
injected through the QUERIES_MEMORY_FRACTION / QUERIES_STORAGE_FRACTION
environment variables documented in queries.py.
The nine times are documented in a scatter plot (x = memory.fraction,
y = executionFraction = 1 - storageFraction, the measured time labels every
point) saved to results/memory_fractions.png, and in
results/memory_fractions.xlsx.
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

MEMORY_FRACTIONS = [0.6, 0.7, 0.8]
STORAGE_FRACTIONS = [0.4, 0.5, 0.6]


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


rows = []
for memory_fraction in MEMORY_FRACTIONS:
    for storage_fraction in STORAGE_FRACTIONS:
        seconds = run_queries({
            'QUERIES_MEMORY_FRACTION': str(memory_fraction),
            'QUERIES_STORAGE_FRACTION': str(storage_fraction)})
        execution_fraction = round(1 - storage_fraction, 2)
        rows.append([memory_fraction, storage_fraction,
                     execution_fraction, seconds])
        print(f'memory_fractions: fraction={memory_fraction} '
              f'storageFraction={storage_fraction} '
              f'(executionFraction={execution_fraction}): {seconds:.2f} seconds')

# Scatter plot: x = memory.fraction, y = executionFraction, label = run time
plt.figure(figsize=(7, 5))
xs = [row[0] for row in rows]
ys = [row[2] for row in rows]
seconds = [row[3] for row in rows]
scatter = plt.scatter(xs, ys, c=seconds, cmap='RdYlGn_r', s=600,
                      edgecolors='black', zorder=3)
for x, y, s in zip(xs, ys, seconds):
    plt.annotate(f'{s:.2f}', (x, y), ha='center', va='center', fontsize=8)
plt.colorbar(scatter, label='query1 + query2 run time (seconds)')
plt.xticks(MEMORY_FRACTIONS)
plt.yticks(sorted({row[2] for row in rows}))
plt.xlabel('spark.memory.fraction')
plt.ylabel('executionFraction = 1 - storageFraction')
plt.title('Query run time vs. memory component allocation')
plt.grid(alpha=0.3, zorder=0)
plt.tight_layout()
plt.savefig(os.path.join(results_dir, 'memory_fractions.png'), dpi=150)
print('memory_fractions: scatter plot saved to results/memory_fractions.png')

# Document the timings in results/
wb = openpyxl.Workbook()
ws = wb.active
ws.append(['spark.memory.fraction', 'spark.memory.storageFraction',
           'executionFraction', 'run time (s)'])
for row in rows:
    ws.append(row)
wb.save(os.path.join(results_dir, 'memory_fractions.xlsx'))
print('memory_fractions: timings saved to results/memory_fractions.xlsx')
