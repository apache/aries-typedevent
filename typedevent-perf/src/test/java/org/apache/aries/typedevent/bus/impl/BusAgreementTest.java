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

package org.apache.aries.typedevent.bus.impl;

import java.util.stream.Stream;

import org.apache.aries.typedevent.perf.workload.Population;
import org.apache.aries.typedevent.perf.workload.PopulationGenerator;
import org.apache.aries.typedevent.perf.workload.Scenario;
import org.apache.aries.typedevent.perf.workload.Scenario.Mix;
import org.apache.aries.typedevent.perf.workload.Scenario.PrefixProfile;
import org.apache.aries.typedevent.perf.workload.TopicTree;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The bus must notify exactly the handlers that the reference matcher expects,
 * for every topic of smaller versions of the E1 scenarios. If this fails, the
 * benchmark would measure wrong behaviour, or the bus has a matching defect.
 */
class BusAgreementTest {

    static Stream<Scenario> scenarios() {
        return Stream.of(Scenario.base(10, 10), Scenario.base(100, 10), Scenario.base(100, 50),
                Scenario.base(100, 90), new Scenario(100, 90, Mix.SINGLE, PrefixProfile.BASE, 4, 1, 0, false),
                new Scenario(100, 90, Mix.MULTI, PrefixProfile.BASE, 4, 1, 0, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.SHALLOW, 4, 1, 0, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.DEEP, 4, 1, 0, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.BASE, 7, 1, 0, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.BASE, 4, 3, 0, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.BASE, 4, 1, 25, false),
                new Scenario(100, 90, Mix.BASE, PrefixProfile.BASE, 4, 1, 0, true));
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void busAgreesWithReferenceMatcher(final Scenario scenario) {
        final TopicTree tree = new TopicTree(scenario.depth(), scenario.fanout());
        for (final double concentration : new double[] { 0, 0.5 }) {
            final Population population = PopulationGenerator.generate(scenario, tree, concentration);
            try (BusHarness harness = new BusHarness(population)) {
                harness.verify(tree.allTopics(), population);
            }
        }
    }
}
