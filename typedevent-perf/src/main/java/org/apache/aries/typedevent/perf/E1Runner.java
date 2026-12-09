/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.aries.typedevent.perf;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.aries.typedevent.bus.impl.MatchingBenchmark;
import org.apache.aries.typedevent.perf.workload.EventStream;
import org.apache.aries.typedevent.perf.workload.MatchBin;
import org.apache.aries.typedevent.perf.workload.Scenario;
import org.apache.aries.typedevent.perf.workload.Scenario.Mix;
import org.apache.aries.typedevent.perf.workload.Scenario.PrefixProfile;
import org.apache.aries.typedevent.perf.workload.ScenarioData;
import org.apache.aries.typedevent.perf.workload.TopicStat;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

/**
 * Runs experiment E1: prepares the scenario data, writes the scenario
 * metadata, then runs one JMH execution per scenario with its reachable bins.
 * <p>
 * Usage: {@code java -jar benchmarks.jar [--profile e1|quick|scaling|smoke] [--include regex]
 * [--out dir] [--data dir] [--commit sha] [--dry-run]}
 */
public final class E1Runner {

    /** JMH settings of a profile, with the fixed cost of a fork for estimates */
    private enum Profile {
        E1(3, 5, 15), SMOKE(1, 1, 2), QUICK(1, 2, 3), SCALING(2, 2, 4);

        final int forks;
        final int warmups;
        final int measurements;

        Profile(int forks, int warmups, int measurements) {
            this.forks = forks;
            this.warmups = warmups;
            this.measurements = measurements;
        }

        double secondsPerPoint() {
            // One second iterations, plus about 2 s of JVM start, pre-touch and setup in each fork
            return forks * (warmups + measurements + 2.0);
        }
    }

    /** One JMH execution: the bins of one scenario measured with one population */
    private record Run(Scenario scenario, ScenarioData data, List<MatchBin> bins) {
    }

    private E1Runner() {
    }

    /**
     * The scenarios of E1: the base grid, the stretch point, and the one-factor
     * sweeps from the cell with 1000 handlers and 90% wildcards
     *
     * @return the scenarios
     */
    public static List<Scenario> e1Scenarios() {
        final List<Scenario> scenarios = new ArrayList<>();
        for (final int handlers : new int[] { 10, 100, 1000, 5000 }) {
            for (final int wildcards : new int[] { 10, 50, 90 }) {
                scenarios.add(Scenario.base(handlers, wildcards));
            }
        }
        scenarios.add(new Scenario(1000, 90, Mix.SINGLE, PrefixProfile.BASE, 4, 1, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.MULTI, PrefixProfile.BASE, 4, 1, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.SHALLOW, 4, 1, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.DEEP, 4, 1, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.BASE, 7, 1, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.BASE, 4, 3, 0, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.BASE, 4, 1, 25, false));
        scenarios.add(new Scenario(1000, 90, Mix.BASE, PrefixProfile.BASE, 4, 1, 0, true));
        return scenarios;
    }

    private static List<Scenario> smokeScenarios() {
        return List.of(Scenario.base(100, 50), Scenario.base(1000, 90));
    }

    /**
     * The points of the SCALING profile: the cost of events matching no handler,
     * one handler and a quarter to a half of them, from 10 to 5000 handlers,
     * and the cases that defeat prefix bucketing
     *
     * @return the bins to measure, by scenario
     */
    private static Map<Scenario, Set<MatchBin>> scalingPoints() {
        final Map<Scenario, Set<MatchBin>> points = new LinkedHashMap<>();
        for (final int handlers : new int[] { 10, 100, 1000, 5000 }) {
            points.put(Scenario.base(handlers, 90), EnumSet.of(MatchBin.NONE, MatchBin.ONE, MatchBin.P25_50));
        }
        points.put(new Scenario(1000, 90, Mix.SINGLE, PrefixProfile.BASE, 4, 1, 0, false), EnumSet.of(MatchBin.NONE));
        points.put(new Scenario(1000, 90, Mix.BASE, PrefixProfile.SHALLOW, 4, 1, 0, false),
                EnumSet.of(MatchBin.NONE));
        return points;
    }

    /**
     * The points of the QUICK profile: enough for the cost model and criteria 1
     * and 3, and the cases that defeat prefix bucketing, in about 2 minutes
     *
     * @return the bins to measure, by scenario
     */
    private static Map<Scenario, Set<MatchBin>> quickPoints() {
        final Map<Scenario, Set<MatchBin>> points = new LinkedHashMap<>();
        points.put(Scenario.base(100, 50), EnumSet.of(MatchBin.NONE, MatchBin.ONE));
        points.put(Scenario.base(100, 90), EnumSet.of(MatchBin.NONE, MatchBin.ONE, MatchBin.P25_50));
        points.put(Scenario.base(1000, 50), EnumSet.of(MatchBin.NONE, MatchBin.ONE));
        points.put(Scenario.base(1000, 90), EnumSet.of(MatchBin.NONE, MatchBin.ONE, MatchBin.P1_10,
                MatchBin.P25_50, MatchBin.P50_75));
        points.put(Scenario.base(5000, 90), EnumSet.of(MatchBin.NONE));
        points.put(new Scenario(1000, 90, Mix.SINGLE, PrefixProfile.BASE, 4, 1, 0, false), EnumSet.of(MatchBin.NONE));
        points.put(new Scenario(1000, 90, Mix.MULTI, PrefixProfile.BASE, 4, 1, 0, false), EnumSet.of(MatchBin.NONE));
        points.put(new Scenario(1000, 90, Mix.BASE, PrefixProfile.SHALLOW, 4, 1, 0, false),
                EnumSet.of(MatchBin.NONE));
        return points;
    }

    public static void main(final String[] args) throws IOException {
        final Map<String, String> options = parse(args);
        final Profile profile = Profile.valueOf(options.getOrDefault("profile", "e1").toUpperCase(Locale.ROOT));
        final Pattern include = Pattern.compile(options.getOrDefault("include", ".*"));
        final String stamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        final Path out = Path.of(options.getOrDefault("out", "target/e1-results/" + stamp)).toAbsolutePath();
        final Path data = Path.of(options.getOrDefault("data", "target/e1-data")).toAbsolutePath();
        final boolean dryRun = options.containsKey("dry-run");

        final Map<Scenario, Set<MatchBin>> quick = profile == Profile.QUICK ? quickPoints()
                : profile == Profile.SCALING ? scalingPoints() : Map.of();
        final List<Scenario> scenarios = (profile == Profile.SMOKE ? smokeScenarios()
                : quick.isEmpty() ? e1Scenarios() : new ArrayList<>(quick.keySet())).stream()
                .filter(s -> include.matcher(s.id()).matches()).collect(Collectors.toList());

        Files.createDirectories(out);
        writeRunProperties(out.resolve("run.properties"), profile, options.getOrDefault("commit", "unknown"));

        final List<Run> plan = new ArrayList<>();
        try (PrintWriter csv = new PrintWriter(
                Files.newBufferedWriter(out.resolve("scenarios.csv"), StandardCharsets.UTF_8))) {
            csv.println("scenario,handlers,wildcard_percent,mix,prefix,depth,filters_per_handler,"
                    + "event_filter_percent,unhandled,concentration,bin,reachable,bin_topics,"
                    + "stream_mean_matched,stream_mean_match_percent,stream_mean_visited");
            for (final Scenario scenario : scenarios) {
                final Instant start = Instant.now();
                final ScenarioData spread = ScenarioData.loadSpread(data, scenario);
                final ScenarioData concentrated = ScenarioData.loadConcentrated(data, scenario);
                final List<MatchBin> spreadBins = new ArrayList<>();
                final List<MatchBin> concentratedBins = new ArrayList<>();
                for (final MatchBin bin : MatchBin.values()) {
                    // The unhandled handler only runs for events that match nothing
                    if (scenario.unhandled() && bin != MatchBin.NONE) {
                        continue;
                    }
                    // QUICK and SCALING measure a fixed subset of the points
                    if (!quick.isEmpty() && !quick.get(scenario).contains(bin)) {
                        continue;
                    }
                    if (spread.reachableBins().contains(bin)) {
                        spreadBins.add(bin);
                        writeMetadata(csv, scenario, spread, bin, true);
                    } else if (concentrated.reachableBins().contains(bin)) {
                        concentratedBins.add(bin);
                        writeMetadata(csv, scenario, concentrated, bin, true);
                    } else {
                        writeMetadata(csv, scenario, spread, bin, false);
                    }
                }
                plan.add(new Run(scenario, spread, spreadBins));
                plan.add(new Run(scenario, concentrated, concentratedBins));
                System.out.printf(Locale.ROOT, "Prepared %s in %d ms: spread bins %s, concentration %.2f bins %s%n",
                        scenario.id(), Duration.between(start, Instant.now()).toMillis(), spreadBins,
                        concentrated.population().concentration(), concentratedBins);
            }
        }

        final int points = plan.stream().mapToInt(r -> r.bins().size()).sum();
        System.out.printf(Locale.ROOT, "%d scenarios, %d benchmark points, estimated %.0f minutes. Results in %s%n",
                scenarios.size(), points, points * profile.secondsPerPoint() / 60, out);
        if (dryRun) {
            return;
        }

        final Instant start = Instant.now();
        final List<String> failed = new ArrayList<>();
        for (final Run run : plan) {
            if (run.bins().isEmpty()) {
                continue;
            }
            final String id = run.scenario().id();
            final int concentration = (int) Math.round(run.data().population().concentration() * 100);
            final Options jmh = new OptionsBuilder()
                    .include(Pattern.quote(MatchingBenchmark.class.getName()) + "\\.deliver$")
                    .param("scenario", id)
                    .param("bin", run.bins().stream().map(MatchBin::name).toArray(String[]::new))
                    .param("concentrationPercent", Integer.toString(concentration))
                    .forks(profile.forks)
                    .warmupIterations(profile.warmups)
                    .warmupTime(TimeValue.seconds(1))
                    .measurementIterations(profile.measurements)
                    .measurementTime(TimeValue.seconds(1))
                    .addProfiler(GCProfiler.class)
                    .jvmArgsAppend("-D" + MatchingBenchmark.DATA_DIRECTORY_PROPERTY + "=" + data, "-Xms2g", "-Xmx2g",
                            "-XX:+AlwaysPreTouch")
                    .resultFormat(ResultFormatType.JSON)
                    .result(out.resolve("jmh-" + id + "_c" + concentration + ".json").toString())
                    .build();
            try {
                new Runner(jmh).run();
            } catch (RunnerException e) {
                // One failed scenario must not lose the others
                failed.add(id + " at concentration " + concentration);
                e.printStackTrace();
            }
        }
        System.out.printf(Locale.ROOT, "E1 finished in %d minutes. Failed scenarios: %s%n",
                Duration.between(start, Instant.now()).toMinutes(), failed);
    }

    private static void writeMetadata(final PrintWriter csv, final Scenario scenario, final ScenarioData data,
            final MatchBin bin, final boolean run) {
        final List<TopicStat> topics = data.topics(bin);
        double matched = Double.NaN;
        double visited = Double.NaN;
        if (!topics.isEmpty()) {
            // The same stream as the benchmark publishes
            final TopicStat[] stream = EventStream.sample(topics, scenario.seed() + bin.ordinal());
            matched = Arrays.stream(stream).mapToInt(TopicStat::matched).average().orElse(Double.NaN);
            visited = Arrays.stream(stream).mapToInt(TopicStat::visited).average().orElse(Double.NaN);
        }
        csv.printf(Locale.ROOT, "%s,%d,%d,%s,%s,%d,%d,%d,%b,%.2f,%s,%b,%d,%.2f,%.3f,%.2f%n", scenario.id(),
                scenario.handlers(), scenario.wildcardPercent(), scenario.mix(), scenario.prefix(), scenario.depth(),
                scenario.filtersPerHandler(), scenario.eventFilterPercent(), scenario.unhandled(),
                data.population().concentration(), bin, run, topics.size(), matched,
                matched * 100 / scenario.handlers(), visited);
    }

    private static void writeRunProperties(final Path file, final Profile profile, final String commit)
            throws IOException {
        final Properties properties = new Properties();
        try (InputStream in = E1Runner.class.getResourceAsStream("/typedevent-perf.properties")) {
            if (in != null) {
                properties.load(in);
            }
        }
        properties.setProperty("commit", commit);
        properties.setProperty("profile", profile.name());
        properties.setProperty("forks", Integer.toString(profile.forks));
        properties.setProperty("warmup.iterations", Integer.toString(profile.warmups));
        properties.setProperty("measurement.iterations", Integer.toString(profile.measurements));
        properties.setProperty("iteration.seconds", "1");
        properties.setProperty("java.version", System.getProperty("java.version"));
        properties.setProperty("java.vm.name", System.getProperty("java.vm.name"));
        properties.setProperty("os.name", System.getProperty("os.name"));
        properties.setProperty("os.arch", System.getProperty("os.arch"));
        properties.setProperty("processors", Integer.toString(Runtime.getRuntime().availableProcessors()));
        try (var writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            properties.store(writer, "E1 run");
        }
    }

    private static Map<String, String> parse(final String[] args) {
        final Map<String, String> options = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("Unexpected argument " + args[i]);
            }
            final String key = args[i].substring(2);
            if ("dry-run".equals(key)) {
                options.put(key, "true");
            } else if (i + 1 < args.length) {
                options.put(key, args[++i]);
            } else {
                throw new IllegalArgumentException("No value for " + args[i]);
            }
        }
        return options;
    }
}
