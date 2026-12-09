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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Builds the handlers of a scenario. The result depends only on the scenario
 * and the concentration, so that the JMH forks rebuild exactly the population
 * that the runner binned.
 */
public final class PopulationGenerator {

    /** Share of cold exact filters, and of events, placed on leaf topics */
    static final double LEAF_SHARE = 0.8;

    private enum WildcardKind {
        SINGLE, MULTI, BOTH
    }

    private PopulationGenerator() {
    }

    /**
     * Generate the handlers of a scenario
     * <p>
     * Each handler is "hot" with probability {@code concentration}: its filters
     * are then placed in the subtree whose path is all zeros, so that some
     * topics match a large share of the handlers.
     *
     * @param scenario      the scenario
     * @param tree          the topic tree of the scenario
     * @param concentration the probability of a handler being hot, from 0 to 1
     * @return the population
     */
    public static Population generate(final Scenario scenario, final TopicTree tree, final double concentration) {
        final Random random = new Random(scenario.seed() * 31 + Math.round(concentration * 1000));
        final int count = scenario.handlers();
        final Set<Integer> wildcardIds = pick(random, count, Math.round(count * scenario.wildcardPercent() / 100f));
        final Set<Integer> filteredIds = pick(random, count, Math.round(count * scenario.eventFilterPercent() / 100f));

        final List<HandlerSpec> handlers = new ArrayList<>(count);
        for (int id = 0; id < count; id++) {
            final boolean wildcard = wildcardIds.contains(id);
            final boolean hot = random.nextDouble() < concentration;
            final Set<String> filters = new LinkedHashSet<>();
            // Hot exact filters have few distinct topics, so give up rather than loop
            for (int attempt = 0; filters.size() < scenario.filtersPerHandler()
                    && attempt < 10 * scenario.filtersPerHandler(); attempt++) {
                filters.add(wildcard ? wildcardFilter(random, scenario, tree, hot) : exactFilter(random, tree, hot));
            }
            handlers.add(new HandlerSpec(id, List.copyOf(filters), wildcard, hot, filteredIds.contains(id)));
        }
        return new Population(scenario, concentration, tree, handlers);
    }

    private static Set<Integer> pick(final Random random, final int count, final int picked) {
        final List<Integer> ids = IntStream.range(0, count).boxed().collect(Collectors.toList());
        Collections.shuffle(ids, random);
        return new HashSet<>(ids.subList(0, picked));
    }

    private static String exactFilter(final Random random, final TopicTree tree, final boolean hot) {
        if (hot) {
            return tree.hotLeaf(random.nextInt(TopicTree.HOT_EXACT_TOPICS));
        }
        final List<String> source = random.nextDouble() < LEAF_SHARE ? tree.leaves() : tree.interior();
        return source.get(random.nextInt(source.size()));
    }

    private static String wildcardFilter(final Random random, final Scenario scenario, final TopicTree tree,
            final boolean hot) {
        final double kindDraw = random.nextDouble();
        final WildcardKind kind = kindDraw < scenario.mix().single ? WildcardKind.SINGLE
                : kindDraw < scenario.mix().single + scenario.mix().multi ? WildcardKind.MULTI : WildcardKind.BOTH;
        final int requested = prefixDepth(random, scenario.prefix().weights);
        final int depth = tree.depth();
        final List<String> tokens = new ArrayList<>();
        switch (kind) {
        case MULTI: {
            // At least one literal: a bare "*" matches every event, so no event could match nothing
            final int prefix = Math.max(1, Math.min(requested, depth - 1));
            addLiterals(random, tree, hot, tokens, 0, prefix);
            tokens.add("*");
            break;
        }
        case SINGLE: {
            final int prefix = Math.min(requested, depth - 1);
            final int lowest = Math.max(prefix + 1, 2);
            final int length = lowest + random.nextInt(depth - lowest + 1);
            addLiterals(random, tree, hot, tokens, 0, prefix);
            tokens.add("+");
            addLiterals(random, tree, hot, tokens, prefix + 1, length);
            break;
        }
        default: {
            // The trailing "*" needs one more level below the literal after "+"
            final int prefix = Math.min(requested, depth - 3);
            addLiterals(random, tree, hot, tokens, 0, prefix);
            tokens.add("+");
            addLiterals(random, tree, hot, tokens, prefix + 1, prefix + 2);
            tokens.add("*");
            break;
        }
        }
        return String.join("/", tokens);
    }

    private static void addLiterals(final Random random, final TopicTree tree, final boolean hot,
            final List<String> tokens, final int fromLevel, final int toLevel) {
        for (int level = fromLevel; level < toLevel; level++) {
            tokens.add(tree.segment(level, hot ? 0 : random.nextInt(tree.fanout())));
        }
    }

    private static int prefixDepth(final Random random, final double[] weights) {
        double draw = random.nextDouble();
        for (int i = 0; i < weights.length; i++) {
            draw -= weights[i];
            if (draw < 0) {
                return i;
            }
        }
        return weights.length - 1;
    }
}
