"""Run several fixture builders in one process, so that they share one JVM.

usage: run_builders.py <JSON list of [script, output_dir, *args]>
"""

import json
import runpy
import sys

for script, *args in json.loads(sys.argv[1]):
    sys.argv = [script, *args]
    runpy.run_path(script, run_name="__main__")
