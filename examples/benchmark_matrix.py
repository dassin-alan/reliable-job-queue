"""Run paired, rotating benchmark blocks. Output is newline-delimited JSON."""
import json
import os
import platform
import sqlite3
from argparse import Namespace

from benchmark import measure


if __name__ == "__main__":
    print(json.dumps(dict(os=platform.system(), python=platform.python_version(),
                          sqlite=sqlite3.sqlite_version, cpus=os.cpu_count())), flush=True)
    settings = [(1, 0), (4, 0), (1, 20), (4, 20)]
    for trial in range(1, 6):
        for workers, fail_every in settings:
            data = measure(Namespace(workers=workers, fail_every=fail_every, jobs=400, padding=128))
            print(json.dumps(dict(trial=trial, **data)), flush=True)
        settings = settings[1:] + settings[:1]
