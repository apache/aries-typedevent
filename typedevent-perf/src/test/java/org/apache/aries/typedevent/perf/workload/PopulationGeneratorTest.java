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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.aries.typedevent.perf.workload.Scenario.Mix;
import org.apache.aries.typedevent.perf.workload.Scenario.PrefixProfile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PopulationGeneratorTest {

    private static final TopicTree TREE = new TopicTree(4, 8);

    @Test
    void scenarioIdentifierRoundTrips() {
        final Scenario scenario = new Scenario(1000, 90, Mix.SINGLE, PrefixProfile.DEEP, 7, 3, 25, true);
        assertEquals(scenario, Scenario.parse(scenario.id()));
    }

    @Test
    void treeHasExpectedSize() {
        assertEquals(4096, TREE.leaves().size());
        assertEquals(64 + 512, TREE.interior().size());
        // Depth 2 and 3 interior and depth 4 leaves of a fan-out 2 tree
        assertEquals(4096 + 576 + 4 + 8 + 16, TREE.allTopics().size());
    }

    @Test
    void generationIsDeterministic() {
        final Scenario scenario = Scenario.base(1000, 50);
        assertEquals(PopulationGenerator.generate(scenario, TREE, 0.3).handlers(),
                PopulationGenerator.generate(scenario, TREE, 0.3).handlers());
    }

    @Test
    void wildcardShareIsExact() {
        final Population population = PopulationGenerator.generate(Scenario.base(1000, 90), TREE, 0);
        assertEquals(900, population.handlers().stream().filter(HandlerSpec::wildcard).count());
        assertTrue(population.handlers().stream().filter(HandlerSpec::wildcard)
                .allMatch(h -> h.filters().stream().allMatch(f -> f.contains("+") || f.contains("*"))));
    }

    @Test
    void noFilterMatchesEveryTopic() {
        final Population population = PopulationGenerator.generate(
                new Scenario(1000, 90, Mix.BASE, PrefixProfile.SHALLOW, 4, 1, 0, false), TREE, 0.5);
        final List<String> filters = population.handlers().stream().flatMap(h -> h.filters().stream())
                .collect(Collectors.toList());
        assertFalse(filters.contains("*"));
        assertEquals(0, population.matchCount("p0/q1/r0/s1"));
    }

    @Test
    void visitedSelectorsFollowTheBucketWalk() {
        final Population population = new Population(Scenario.base(3, 100), 0, TREE,
                List.of(new HandlerSpec(0, List.of("a0/*"), true, false, false),
                        new HandlerSpec(1, List.of("+/b1/c1/d1"), true, false, false),
                        new HandlerSpec(2, List.of("a1/b0/+/d0"), true, false, false)));
        // Prefixes a0/b1/c1/, a0/b1/, a0/ and "" are visited; a1/b0/ is not
        assertEquals(2, population.visitedSelectors("a0/b1/c1/d1"));
    }

    @Test
    void highBinIsReachableForBaseCell() {
        final ScenarioData data = ScenarioData.computeConcentrated(Scenario.base(1000, 90));
        assertTrue(data.reachableBins().contains(MatchBin.P50_75), () -> data.reachableBins().toString());
    }

    @Test
    void dataFileRoundTrips(@TempDir final Path directory) throws Exception {
        final Scenario scenario = Scenario.base(100, 50);
        final ScenarioData written = ScenarioData.computeSpread(scenario);
        written.write(directory);
        final ScenarioData read = ScenarioData.read(directory, scenario, 0);
        assertEquals(written.reachableBins(), read.reachableBins());
        assertEquals(written.population().handlers(), read.population().handlers());
        for (final MatchBin bin : MatchBin.values()) {
            assertEquals(written.topics(bin), read.topics(bin));
        }
    }
}
