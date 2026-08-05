import os, getpass

task = 'part2'

# Colab home
home = os.getcwd() # Working directory

# Local/Virtual Machine home
vm_home = f'/home/{getpass.getuser()}'
if os.path.isdir(os.path.join(vm_home, task)): home = vm_home

# Task path
task_dir = os.path.join(home, task)
if os.path.basename(os.path.dirname(os.path.abspath(__file__))) == task:
    # The script itself sits inside part2 - use its own location
    task_dir = os.path.dirname(os.path.abspath(__file__))

# Directories to complete (created only if their path does not exist,
# so re-running the pipeline never stops with an error)
data_dir = os.path.join(task_dir, 'data')
dirs_paths = [
    data_dir,
    os.path.join(data_dir, 'raw'),
    os.path.join(data_dir, 'staged'),
    os.path.join(data_dir, 'cleaned'),
    os.path.join(data_dir, 'transformed'),
    os.path.join(task_dir, 'docs'),
    os.path.join(task_dir, 'stages'),
    os.path.join(task_dir, 'results'),
]
for path in dirs_paths:
    if not os.path.exists(path): os.mkdir(path)

print('build_directories: project directories are in place under', task_dir)
