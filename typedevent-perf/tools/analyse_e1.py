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
"""Summarise an E1 run: join the JMH results with the scenario metadata, fit
the cost model and check the E1 decision criteria of the analysis plan.

Usage: analyse_e1.py <results directory> [<baseline results directory>]

Writes summary.csv and report.md to the results directory. With a baseline,
the report also compares every point measured in both runs. Standard library
only, Python 3.10 or later.
"""

import csv
import json
import sys
from pathlib import Path

BINS = ["NONE", "ONE", "P0_1", "P1_10", "P10_25", "P25_50", "P50_75", "P75_100"]
BASE = "_mix-base_pre-base_d4_f1_ef0_u0"
# Criterion 1 of the plan: identification cost of an event matching nothing
NONE_BUDGET_NS = 5000.0
# Criterion 3 of the plan: at most a doubling for ten times the handlers
GROWTH_LIMIT = 2.0
# Short runs have 5 to 10% noise, so smaller changes are reported as no change
SIGNIFICANT_CHANGE = 0.10


def load(results):
    metadata = {}
    with open(results / "scenarios.csv", newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            metadata[(row["scenario"], row["bin"])] = row
    rows = []
    for path in sorted(results.glob("jmh-*.json")):
        for entry in json.loads(path.read_text(encoding="utf-8")):
            params = entry["params"]
            meta = metadata[(params["scenario"], params["bin"])]
            alloc = next((m["score"] for name, m in entry.get("secondaryMetrics", {}).items()
                          if name.endswith("gc.alloc.rate.norm")), float("nan"))
            rows.append({
                "scenario": params["scenario"],
                "handlers": int(meta["handlers"]),
                "wildcard_percent": int(meta["wildcard_percent"]),
                "bin": params["bin"],
                "concentration": float(meta["concentration"]),
                "bin_topics": int(meta["bin_topics"]),
                "mean_matched": float(meta["stream_mean_matched"]),
                "mean_match_percent": float(meta["stream_mean_match_percent"]),
                "mean_visited": float(meta["stream_mean_visited"]),
                "ns_per_event": entry["primaryMetric"]["score"],
                "ns_error": entry["primaryMetric"]["scoreError"],
                "bytes_per_event": alloc,
            })
    rows.sort(key=lambda r: (r["scenario"], BINS.index(r["bin"])))
    return rows


def solve(matrix, vector):
    """Gaussian elimination with partial pivoting."""
    n = len(vector)
    a = [list(matrix[i]) + [vector[i]] for i in range(n)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(a[r][col]))
        a[col], a[pivot] = a[pivot], a[col]
        if abs(a[col][col]) < 1e-12:
            raise ValueError("singular system")
        for r in range(n):
            if r != col:
                factor = a[r][col] / a[col][col]
                a[r] = [x - factor * y for x, y in zip(a[r], a[col])]
    return [a[i][n] / a[i][i] for i in range(n)]


def fit(rows):
    """Least squares fit of ns = fixed + per_visited * visited + per_matched * matched."""
    xs = [(1.0, r["mean_visited"], r["mean_matched"]) for r in rows]
    ys = [r["ns_per_event"] for r in rows]
    xtx = [[sum(x[i] * x[j] for x in xs) for j in range(3)] for i in range(3)]
    xty = [sum(x[i] * y for x, y in zip(xs, ys)) for i in range(3)]
    coefficients = solve(xtx, xty)
    predicted = [sum(c * v for c, v in zip(coefficients, x)) for x in xs]
    mean = sum(ys) / len(ys)
    total = sum((y - mean) ** 2 for y in ys)
    residual = sum((y - p) ** 2 for y, p in zip(ys, predicted))
    return coefficients, 1 - residual / total if total else float("nan")


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    results = Path(sys.argv[1])
    rows = load(results)
    if not rows:
        sys.exit("No JMH results in " + str(results))

    with open(results / "summary.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    lines = ["# E1 handler identification results", ""]
    props = results / "run.properties"
    if props.exists():
        lines += ["Run: " + ", ".join(
            l.strip() for l in props.read_text(encoding="utf-8").splitlines()
            if l and not l.startswith("#") and l.split("=")[0] in
            ("commit", "bus.version", "java.version", "os.arch", "processors", "profile")), ""]

    # Cost model over every point
    (fixed, per_visited, per_matched), r2 = fit(rows)
    lines += ["## Cost model", "",
              "Least squares fit over all %d points: ns per event = %.0f + %.1f x selectors tested "
              "+ %.1f x handlers matched (R squared %.3f)." % (len(rows), fixed, per_visited, per_matched, r2), ""]

    # Base grid table
    lines += ["## Base grid: ns per event (bytes allocated per event)", "",
              "| Handlers | Wildcards | " + " | ".join(BINS) + " |",
              "|---|---|" + "---|" * len(BINS)]
    by_key = {(r["scenario"], r["bin"]): r for r in rows}
    for handlers in (10, 100, 1000, 5000):
        for wildcards in (10, 50, 90):
            scenario = "H%d_W%d%s" % (handlers, wildcards, BASE)
            cells = []
            for b in BINS:
                r = by_key.get((scenario, b))
                cells.append("%.0f (%.0f)" % (r["ns_per_event"], r["bytes_per_event"]) if r else "n/r")
            lines.append("| %d | %d%% | %s |" % (handlers, wildcards, " | ".join(cells)))
    lines += ["", "n/r: not reachable or not run.", ""]

    # Sweeps from H1000 W90
    lines += ["## Sweeps from 1000 handlers, 90% wildcards: ns per event", "",
              "| Scenario | " + " | ".join(BINS) + " |", "|---|" + "---|" * len(BINS)]
    for scenario in sorted({r["scenario"] for r in rows if r["scenario"].startswith("H1000_W90_")}):
        cells = []
        for b in BINS:
            r = by_key.get((scenario, b))
            cells.append("%.0f" % r["ns_per_event"] if r else "n/r")
        lines.append("| %s | %s |" % (scenario, " | ".join(cells)))
    lines.append("")

    # Criterion 1
    lines += ["## Decision criteria (E1 part only)", ""]
    none = by_key.get(("H1000_W90" + BASE, "NONE"))
    if none:
        verdict = "PASS" if none["ns_per_event"] < NONE_BUDGET_NS else "FAIL"
        lines.append("- Criterion 1, event matching no handler at 1000 handlers and 90%% wildcards: "
                     "%.0f ns against a budget of %.0f ns: %s." % (none["ns_per_event"], NONE_BUDGET_NS, verdict))
    else:
        lines.append("- Criterion 1: the NONE bin was not measured for the base cell.")

    # Criterion 3: growth of the identification cost from 100 to 1000 handlers. Only the
    # NONE and ONE bins are compared: they match at most one handler, so the cost is the
    # selector scan alone. Subtracting a fitted per-matched cost from the broad bins leaves
    # residuals of a few hundred ns at 100 handlers, which makes their ratio noise.
    ratios = []
    for wildcards in (10, 50, 90):
        for b in ("NONE", "ONE"):
            small = by_key.get(("H100_W%d%s" % (wildcards, BASE), b))
            large = by_key.get(("H1000_W%d%s" % (wildcards, BASE), b))
            if small and large:
                ratios.append((large["ns_per_event"] / small["ns_per_event"], wildcards, b))
    if ratios:
        worst = max(ratios)
        verdict = "PASS" if worst[0] <= GROWTH_LIMIT else "FAIL"
        lines.append("- Criterion 3, growth of the cost of an event matching at most one handler from 100 to "
                     "1000 handlers: worst ratio %.2f (W %d%%, bin %s) against a limit of %.1f: %s. All ratios: %s." % (
                         worst[0], worst[1], worst[2], GROWTH_LIMIT, verdict,
                         ", ".join("W%d %s %.2f" % (w, b, r) for r, w, b in ratios)))
    else:
        lines.append("- Criterion 3: the NONE and ONE bins were not measured at 100 and 1000 handlers.")

    # Information only: marginal cost per matched handler, NONE taken as the scan cost
    marginal = []
    for wildcards in (10, 50, 90):
        for handlers in (100, 1000):
            scenario = "H%d_W%d%s" % (handlers, wildcards, BASE)
            none_row = by_key.get((scenario, "NONE"))
            broad = by_key.get((scenario, "P25_50"))
            if none_row and broad and broad["mean_matched"] > 0:
                marginal.append("H%d W%d %.0f ns" % (handlers, wildcards,
                    (broad["ns_per_event"] - none_row["ns_per_event"]) / broad["mean_matched"]))
    if marginal:
        lines.append("- Information: cost per matched handler in the P25_50 bin, above the NONE cost: "
                     + ", ".join(marginal) + ". Growth with the handler count indicates a superlinear "
                     "per-handler cost.")
    lines += ["- Criteria 2 and 4 need E3 and the E6 prototypes.", ""]

    if len(sys.argv) == 3:
        lines += compare(rows, load(Path(sys.argv[2])), sys.argv[2])

    (results / "report.md").write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))


def compare(rows, baseline_rows, baseline_name):
    """Before and after table of the points measured in both runs."""
    before = {(r["scenario"], r["bin"]): r for r in baseline_rows}
    lines = ["## Comparison with " + baseline_name, "",
             "| Scenario | Bin | Before ns | After ns | After / before | Before bytes | After bytes |",
             "|---|---|---|---|---|---|---|"]
    for r in rows:
        b = before.get((r["scenario"], r["bin"]))
        if not b:
            continue
        ratio = r["ns_per_event"] / b["ns_per_event"]
        flag = "" if abs(ratio - 1) < SIGNIFICANT_CHANGE else " *"
        lines.append("| %s | %s | %.0f | %.0f | %.2f%s | %.0f | %.0f |" % (
            r["scenario"], r["bin"], b["ns_per_event"], r["ns_per_event"], ratio, flag,
            b["bytes_per_event"], r["bytes_per_event"]))
    if len(baseline_rows) >= 3:
        (f0, v0, m0), _ = fit(baseline_rows)
        lines += ["", "Baseline cost model: ns per event = %.0f + %.1f x selectors tested "
                  "+ %.1f x handlers matched." % (f0, v0, m0)]
    lines += ["", "* change of %d%% or more; smaller changes are within the noise of a short run." % (
        SIGNIFICANT_CHANGE * 100), ""]
    return lines


if __name__ == "__main__":
    main()
