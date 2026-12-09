#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Compare runs of several versions of the bus, typically with the scaling profile.

Usage: compare_scaling.py <name>=<results directory> [<name>=<results directory> ...]

The first run is the reference for the ratios. Prints a Markdown report.
Standard library only, Python 3.10 or later.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import analyse_e1 as a  # noqa: E402

if len(sys.argv) < 3 or any("=" not in arg for arg in sys.argv[1:]):
    sys.exit(__doc__)
runs = dict(arg.split("=", 1) for arg in sys.argv[1:])
versions = list(runs)
rows = {v: {(r["scenario"], r["bin"]): r for r in a.load(Path(runs[v]))} for v in versions}
keys = list(rows[versions[0]].keys())


def short(scenario):
    parts = scenario.split("_")
    extra = {"mix-single": "single-level only", "pre-shallow": "shallow prefixes"}
    label = "%s handlers" % parts[0][1:]
    for p in parts:
        if p in extra:
            label += ", " + extra[p]
    return label


def fmt(ns):
    return "%.0f ns" % ns if ns < 10000 else "%.1f us" % (ns / 1000)


out = ["# Scaling measurement", "",
       "Interleaved SCALING runs (2 forks, 2 warm-up and 4 measurement iterations of 1 s per point), "
       "90% wildcards, publisher-side cost per event. Error is the JMH 99.9% confidence half-width.", ""]

out += ["## Cost per event", "", "| Workload | Bin | Matched | " + " | ".join(versions) + " |",
        "|-|-|-|" + "-|" * len(versions)]
for k in keys:
    base = rows[versions[0]][k]["ns_per_event"]
    cells = []
    for v in versions:
        r = rows[v].get(k)
        if r is None:
            cells.append("n/r")
            continue
        ns = r["ns_per_event"]
        cell = "%s +/- %.0f%%" % (fmt(ns), 100 * r["ns_error"] / ns)
        if v != versions[0]:
            cell += " (%.2fx)" % (ns / base)
        cells.append(cell)
    out.append("| %s | %s | %.0f | %s |" % (short(k[0]), k[1], rows[versions[0]][k]["mean_matched"], " | ".join(cells)))

out += ["", "## Growth with the number of handlers", "",
        "Cost at N handlers divided by the cost at 100 handlers, same bin.", "",
        "| Bin | Handlers | " + " | ".join(versions) + " |", "|-|-|" + "-|" * len(versions)]
for b in ("NONE", "ONE", "P25_50"):
    for h in (10, 1000, 5000):
        cells = []
        for v in versions:
            small = rows[v].get(("H100" + "_W90" + a.BASE, b))
            large = rows[v].get(("H%d_W90%s" % (h, a.BASE), b))
            cells.append("%.2f" % (large["ns_per_event"] / small["ns_per_event"]) if small and large else "n/r")
        out.append("| %s | %d | %s |" % (b, h, " | ".join(cells)))

out += ["", "## Bytes allocated per event", "", "| Workload | Bin | " + " | ".join(versions) + " |",
        "|-|-|" + "-|" * len(versions)]
for k in keys:
    out.append("| %s | %s | %s |" % (short(k[0]), k[1], " | ".join(
        "%.0f" % rows[v][k]["bytes_per_event"] if k in rows[v] else "n/r" for v in versions)))

print("\n".join(out))
