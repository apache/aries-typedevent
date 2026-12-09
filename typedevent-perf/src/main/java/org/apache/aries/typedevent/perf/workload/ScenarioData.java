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

package org.apache.aries.typedevent.perf.workload;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The topics of a scenario, binned by match share, and the concentration that
 * made the high bins reachable. The runner computes it once and writes it to a
 * file that the JMH forks read.
 */
public final class ScenarioData {

    /** A bin with fewer topics is reported as not reachable */
    public static final int MIN_TOPICS_PER_BIN = 2;

    /** Increase when generation changes, so that stale files are rebuilt */
    static final int FORMAT_VERSION = 2;

    private static final double[] CONCENTRATIONS = { 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 0.9 };

    private final Population population;
    private final Map<MatchBin, List<TopicStat>> bins;

    private ScenarioData(final Population population, final Map<MatchBin, List<TopicStat>> bins) {
        this.population = population;
        this.bins = bins;
    }

    /**
     * Bin every topic for a population with handlers spread over the whole tree
     * (concentration 0). This is the population used for every bin it reaches.
     *
     * @param scenario the scenario
     * @return the binned topics
     */
    public static ScenarioData computeSpread(final Scenario scenario) {
        final TopicTree tree = new TopicTree(scenario.depth(), scenario.fanout());
        return bin(PopulationGenerator.generate(scenario, tree, 0));
    }

    /**
     * Find the lowest concentration above 0 for which the (50%, 75%] bin is
     * reachable, or else the one that reaches the highest bin, and bin every
     * topic. This population is only used for the bins that the spread
     * population does not reach: a high share of matched handlers needs most
     * handlers in one subtree, which would distort the other bins.
     *
     * @param scenario the scenario
     * @return the binned topics
     */
    public static ScenarioData computeConcentrated(final Scenario scenario) {
        final TopicTree tree = new TopicTree(scenario.depth(), scenario.fanout());
        ScenarioData best = null;
        for (final double concentration : CONCENTRATIONS) {
            final ScenarioData candidate = bin(PopulationGenerator.generate(scenario, tree, concentration));
            if (candidate.reachableBins().contains(MatchBin.P50_75)) {
                return candidate;
            }
            if (best == null || candidate.highestReachable() > best.highestReachable()) {
                best = candidate;
            }
        }
        return best;
    }

    private static ScenarioData bin(final Population population) {
        final Map<MatchBin, List<TopicStat>> bins = new EnumMap<>(MatchBin.class);
        final TopicTree tree = population.tree();
        for (final String topic : tree.allTopics()) {
            final int matched = population.matchCount(topic);
            bins.computeIfAbsent(MatchBin.of(matched, population.scenario().handlers()), b -> new ArrayList<>())
                    .add(new TopicStat(topic, matched, population.visitedSelectors(topic), tree.isInterior(topic)));
        }
        return new ScenarioData(population, bins);
    }

    private int highestReachable() {
        return reachableBins().stream().mapToInt(MatchBin::ordinal).max().orElse(-1);
    }

    public Population population() {
        return population;
    }

    /**
     * The bins with at least {@link #MIN_TOPICS_PER_BIN} topics
     *
     * @return the bins, in increasing order
     */
    public Set<MatchBin> reachableBins() {
        final Set<MatchBin> result = EnumSet.noneOf(MatchBin.class);
        bins.forEach((bin, topics) -> {
            if (topics.size() >= MIN_TOPICS_PER_BIN) {
                result.add(bin);
            }
        });
        return result;
    }

    /**
     * The topics of a bin
     *
     * @param bin the bin
     * @return the topics, empty if none
     */
    public List<TopicStat> topics(final MatchBin bin) {
        return Collections.unmodifiableList(bins.getOrDefault(bin, List.of()));
    }

    /**
     * The file that holds the data of a scenario for one concentration
     *
     * @param directory     the data directory
     * @param scenario      the scenario
     * @param concentration the concentration
     * @return the file
     */
    public static Path file(final Path directory, final Scenario scenario, final double concentration) {
        return directory.resolve(String.format(Locale.ROOT, "%s_c%d.tsv", scenario.id(),
                Math.round(concentration * 100)));
    }

    private static Path concentrationFile(final Path directory, final Scenario scenario) {
        return directory.resolve(scenario.id() + ".concentration");
    }

    /**
     * Write the data to its file in a directory
     *
     * @param directory the data directory
     * @throws IOException if the file cannot be written
     */
    public void write(final Path directory) throws IOException {
        Files.createDirectories(directory);
        try (BufferedWriter writer = Files.newBufferedWriter(
                file(directory, population.scenario(), population.concentration()),
                StandardCharsets.UTF_8)) {
            writer.write(String.format(Locale.ROOT, "#format\t%d%n#concentration\t%s%n", FORMAT_VERSION,
                    Double.toString(population.concentration())));
            for (final Map.Entry<MatchBin, List<TopicStat>> entry : bins.entrySet()) {
                for (final TopicStat stat : entry.getValue()) {
                    writer.write(String.format(Locale.ROOT, "%s\t%s\t%d\t%d\t%b%n", entry.getKey(), stat.topic(),
                            stat.matched(), stat.visited(), stat.interior()));
                }
            }
        }
    }

    /**
     * Read the data of a scenario for one concentration and rebuild its
     * population
     *
     * @param directory     the data directory
     * @param scenario      the scenario
     * @param concentration the concentration
     * @return the data, or null if there is no file or it has an older format
     * @throws IOException if the file cannot be read
     */
    public static ScenarioData read(final Path directory, final Scenario scenario, final double concentration)
            throws IOException {
        final Path file = file(directory, scenario, concentration);
        if (!Files.isRegularFile(file)) {
            return null;
        }
        double stored = -1;
        final Map<MatchBin, List<TopicStat>> bins = new EnumMap<>(MatchBin.class);
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                final String[] fields = line.split("\t");
                if ("#format".equals(fields[0])) {
                    if (Integer.parseInt(fields[1]) != FORMAT_VERSION) {
                        return null;
                    }
                } else if ("#concentration".equals(fields[0])) {
                    stored = Double.parseDouble(fields[1]);
                } else {
                    bins.computeIfAbsent(MatchBin.valueOf(fields[0]), b -> new ArrayList<>())
                            .add(new TopicStat(fields[1], Integer.parseInt(fields[2]), Integer.parseInt(fields[3]),
                                    Boolean.parseBoolean(fields[4])));
                }
            }
        } catch (RuntimeException e) {
            throw new WorkloadException("Malformed scenario data in " + file, e);
        }
        if (stored < 0) {
            throw new WorkloadException("No concentration in " + file);
        }
        final TopicTree tree = new TopicTree(scenario.depth(), scenario.fanout());
        return new ScenarioData(PopulationGenerator.generate(scenario, tree, stored), bins);
    }

    /**
     * Read the spread data of a scenario, or compute and write it if the file is
     * missing or stale
     *
     * @param directory the data directory
     * @param scenario  the scenario
     * @return the data
     * @throws IOException if the file cannot be read or written
     */
    public static ScenarioData loadSpread(final Path directory, final Scenario scenario) throws IOException {
        final ScenarioData existing = read(directory, scenario, 0);
        if (existing != null) {
            return existing;
        }
        final ScenarioData computed = computeSpread(scenario);
        computed.write(directory);
        return computed;
    }

    /**
     * Read the concentrated data of a scenario, or search for the concentration
     * and write the data if it is missing or stale
     *
     * @param directory the data directory
     * @param scenario  the scenario
     * @return the data
     * @throws IOException if a file cannot be read or written
     */
    public static ScenarioData loadConcentrated(final Path directory, final Scenario scenario) throws IOException {
        final Path index = concentrationFile(directory, scenario);
        if (Files.isRegularFile(index)) {
            final String[] fields = Files.readString(index, StandardCharsets.UTF_8).trim().split("\t");
            if (fields.length == 2 && Integer.parseInt(fields[0]) == FORMAT_VERSION) {
                final ScenarioData existing = read(directory, scenario, Double.parseDouble(fields[1]));
                if (existing != null) {
                    return existing;
                }
            }
        }
        final ScenarioData computed = computeConcentrated(scenario);
        computed.write(directory);
        Files.writeString(index, FORMAT_VERSION + "\t" + computed.population().concentration(),
                StandardCharsets.UTF_8);
        return computed;
    }
}
