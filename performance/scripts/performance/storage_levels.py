'''
Stage 5 - storage_levels.py
Measures the effect of intermediate storage (persist) of the query-table
data frame on the total run time of the two business queries.
queries.py is executed for two of the five storageLevel options -
MEMORY_ONLY and DISK_ONLY (the two extremes: pure-memory storage vs
pure-disk storage) - and once more without persist, for reference.
Every run is executed as a SEPARATE PROCESS (a fresh JVM and a fresh Spark
session), so no run benefits from the caches of the previous one; the
candidate level is injected through the QUERIES_PERSIST environment
variable documented in queries.py.
'''
import os, re, subprocess, sys
import openpyxl

# Paths (relative to the working directory, as required)
root = os.getcwd()
data_dir = os.path.join(root, "data")
results_dir = os.path.join(root, "results")

LEVELS = ['NONE', 'MEMORY_ONLY', 'DISK_ONLY']  # NONE = no persist (reference)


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
for level in LEVELS:
    times[level] = run_queries({'QUERIES_PERSIST': level})
    print(f'storage_levels: persist={level}: {times[level]:.2f} seconds')

# Document the timings in results/
wb = openpyxl.Workbook()
ws = wb.active
ws.append(['persist storage level', 'run time (s)'])
for level, seconds in times.items():
    ws.append([level, seconds])
wb.save(os.path.join(results_dir, 'storage_levels.xlsx'))
print('storage_levels: timings saved to results/storage_levels.xlsx')
