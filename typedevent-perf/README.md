# Typed Event performance harness

Benchmarks for the Apache Aries Typed Event bus. This module is standalone and is not part of the reactor build, so it never enters a release.

It currently implements experiment **E1** of the performance analysis plan: the publisher-side cost of one event (handler identification), from the `deliver` call until the batch is queued, for populations of 10 to 5000 handlers with 10%, 50% and 90% wildcard filters.

## Build

The harness uses the bus snapshot from this repository:

```bash
mvn install -DskipTests -pl org.apache.aries.typedevent.bus -am
```

```bash
mvn -f typedevent-perf/pom.xml package
```

The build runs the unit tests, including `BusAgreementTest`. This test checks that the bus notifies exactly the handlers that an independent reference matcher (written from specification section 157.4.3) expects, for every topic of smaller versions of the E1 scenarios. If it fails, either the harness or the bus is wrong, and no measurement can be trusted.

## Run

Run from the `typedevent-perf` directory. The full E1 run takes about 2 hours (100 benchmark points, 3 forks of 5 warm-up and 15 measurement iterations of 1 s each):

```bash
java -jar target/benchmarks.jar --commit "$(git rev-parse HEAD)"
```

Options:

| Option | Default | Meaning |
|---|---|---|
| `--profile e1\|quick\|scaling\|smoke` | `e1` | `quick` runs 16 fixed points in about 2 minutes and `scaling` 13 points in about 4 minutes (see below); `smoke` runs two scenarios with minimal iterations in about 1 minute |
| `--include <regex>` | `.*` | Only the scenarios whose identifier matches |
| `--out <dir>` | `target/e1-results/<timestamp>` | Results directory |
| `--data <dir>` | `target/e1-data` | Scenario data cache, rebuilt when the generator format changes |
| `--commit <sha>` | `unknown` | Recorded in `run.properties` |
| `--dry-run` | | Prepare the data, write the metadata and print the estimate only |

Use a quiet machine with a fixed CPU frequency. The run uses one extra core for the queue drainer, which spins. Results from a laptop are suitable for checking the harness, not for the report.

Then summarise:

```bash
python3 tools/analyse_e1.py target/e1-results/<timestamp>
```

This writes `summary.csv` and `report.md`: the cost model fit, the base grid, the sweeps, and the E1 decision criteria (1 and 3) of the plan.

## Comparing a change to the bus

The `quick` profile measures a fixed set of 16 points with 1 fork of 2 warm-up and 3 measurement iterations, in about 2 minutes:

- NONE and ONE at 100 and 1000 handlers, with 50% and 90% wildcards, for criteria 1 and 3.
- P25_50 at 100 handlers, and P1_10, P25_50 and P50_75 at 1000 handlers, all with 90% wildcards, for the cost per matched handler.
- NONE for the cases that defeat prefix bucketing: single-level wildcards only, multi-level only and shallow prefixes at 1000 handlers, and 5000 handlers.

Measure a baseline, reinstall the bus with the change, rebuild the harness (which reruns `BusAgreementTest`), then measure again:

```bash
java -jar target/benchmarks.jar --profile quick --out target/e1-results/before
java -jar target/benchmarks.jar --profile quick --out target/e1-results/after
python3 tools/analyse_e1.py target/e1-results/after target/e1-results/before
```

The `scaling` profile measures events matching no handler, one handler and 25-50% of the handlers at 10, 100, 1000 and 5000 handlers with 90% wildcards, plus the single-level and shallow-prefix cases at 1000 handlers, with 2 forks of 2 warm-up and 4 measurement iterations. To compare several versions of the bus, build one `benchmarks.jar` per version and run them in turn for each scenario (`--include '^<scenario id>$'`), so that a change in machine conditions affects every version alike. `tools/compare_scaling.py` then tabulates the cost, the growth with the number of handlers and the allocation of each version.

With a second directory, `report.md` adds a table of every point measured in both runs with the ratio after / before. Changes under 10% are within the noise of a short run and are not flagged. Compare `quick` runs only with other `quick` runs: the shorter warm-up makes them about 10% slower than the `e1` profile.

## What is measured

- **Scenarios** (`E1Runner.e1Scenarios`): the base grid of 10, 100, 1000 and 5000 handlers with 10%, 50% and 90% wildcards, and one-factor sweeps from 1000 handlers with 90% wildcards: wildcard mix (single level only, multi-level only), literal prefix depth (shallow, deep), topic depth 7, 3 filters per handler, 25% of handlers with an event filter, and an unhandled event handler.
- **Topics**: a tree of depth 4 and fan-out 8 (4096 leaves, 576 interior topics), and a small tree that no filter names, so that events matching no handler exist. Depth 7 uses fan-out 4. 20% of the events go to interior topics.
- **Wildcards**: the base mix is 50% single level (`a3/+/c2/d1`), 30% multi-level (`a3/b5/*`) and 20% both (`a3/+/c2/*`). The literal prefix depth before the first wildcard is 0, 1, 2 or 3 segments with weights 10%, 30%, 40% and 20%. A bare `*` is never generated: it matches every event, so no event could match nothing.
- **Match bins**: every topic is binned by the share of handlers it matches: `NONE`, `ONE` (exactly one handler), then `P0_1`, `P1_10`, `P10_25`, `P25_50`, `P50_75`, `P75_100` (percent). A bin needs at least 2 topics to be measured.
- **Two populations per scenario**: bins are measured first with handlers spread over the whole tree (concentration 0). Bins that this population cannot reach use a second population in which a share of the handlers (the lowest concentration from 5% to 90% that reaches `P50_75`) subscribes in one hot subtree. More than half the handlers matching one event requires more than half of them to subscribe there, so that population is only used where it is needed. `scenarios.csv` records which population each bin used.
- **Cost model**: for each topic the harness records the number of matched handlers and the number of selectors the bus tests (the exact-topic selectors and the wildcard selectors stored under each prefix that the bus visits). `analyse_e1.py` fits time per event against both.

## End-to-end delivery

`DeliveryBenchmark` measures the cost of an event with its handlers notified, outside `E1Runner`. In `serial` mode the benchmark thread publishes the event and runs its queued batch, which gives the publisher and delivery work together. In `pipeline` mode a separate thread runs the batches, as the bus delivery thread does, and the publisher waits while 64 batches are queued, which gives the time per event of the slower thread. Run it with the JMH main class and the scenario parameters of a measured point:

```
java -cp target/benchmarks.jar org.openjdk.jmh.Main DeliveryBenchmark -f 2 -wi 2 -i 4 -w 1s -r 1s -prof gc \
  -jvmArgsAppend -Dtypedevent.perf.data=target/e1-data \
  -p scenario=H1000_W90_mix-base_pre-base_d4_f1_ef0_u0 -p bin=P25_50 -p concentrationPercent=90
```

## Method notes

- The benchmark lives in the bus package to call the package-private registration methods, as the bus unit tests do. The bus delivery thread is not started: in the matching benchmark a spinning drainer discards the queued batches, so that the measurement contains no delivery and no thread wake-up cost.
- Each trial checks the delivered handler sets against the reference matcher for every topic it publishes before measuring, and fails if they differ.
- Logging goes through Logback at WARN, so that the log level guards cost what they cost in production.
- JVM settings: 2 GB fixed heap, pre-touched, default collector. The GC profiler reports bytes allocated per event.
