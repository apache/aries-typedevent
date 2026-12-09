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

import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

/**
 * The topics that a benchmark publishes to, in order
 */
public final class EventStream {

    /** A power of two, so that the benchmark can cycle with a mask */
    public static final int SIZE = 1024;

    private static final double INTERIOR_SHARE = 1 - PopulationGenerator.LEAF_SHARE;

    private EventStream() {
    }

    /**
     * Sample the topics of a bin, interior topics with a probability of 20%
     * when the bin has both kinds
     *
     * @param topics the topics of the bin
     * @param seed   the seed
     * @return {@link #SIZE} topics
     */
    public static TopicStat[] sample(final List<TopicStat> topics, final long seed) {
        if (topics.isEmpty()) {
            throw new WorkloadException("The bin has no topics");
        }
        final List<TopicStat> interior = topics.stream().filter(TopicStat::interior).collect(Collectors.toList());
        final List<TopicStat> leaves = topics.stream().filter(t -> !t.interior()).collect(Collectors.toList());
        final Random random = new Random(seed);
        final TopicStat[] stream = new TopicStat[SIZE];
        for (int i = 0; i < SIZE; i++) {
            final boolean useInterior = !interior.isEmpty()
                    && (leaves.isEmpty() || random.nextDouble() < INTERIOR_SHARE);
            final List<TopicStat> source = useInterior ? interior : leaves;
            stream[i] = source.get(random.nextInt(source.size()));
        }
        return stream;
    }
}
