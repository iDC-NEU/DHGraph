#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Generate the fixed it-2004 extreme-power-law workload.

This is a thin, reproducible entry point around inject_large_vertices.py:
1000 new source vertices, each with exactly 1,000,000 distinct random
destinations.  Extra options are passed through, so --src and --out-dir are
still required by the underlying injector.
"""

import sys

from inject_large_vertices import main


if __name__ == "__main__":
    # Put defaults first; argparse lets an explicitly supplied option later
    # on the command line override these values for small dry runs.
    sys.argv[1:1] = ["--m", "1000", "--k", "1000000"]
    main()
