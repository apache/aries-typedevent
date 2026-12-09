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
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The handlers of one scenario, with the reference matches and the selector
 * count model used to explain the measurements
 */
public final class Population {

    private final Scenario scenario;
    private final double concentration;
    private final TopicTree tree;
    private final List<HandlerSpec> handlers;
    private final List<Pattern[]> patterns;
    private final Map<String, Integer> exactSelectors = new HashMap<>();
    private final Map<String, Integer> wildcardSelectors = new HashMap<>();

    Population(final Scenario scenario, final double concentration, final TopicTree tree,
            final List<HandlerSpec> handlers) {
        this.scenario = scenario;
        this.concentration = concentration;
        this.tree = tree;
        this.handlers = Collections.unmodifiableList(new ArrayList<>(handlers));
        this.patterns = new ArrayList<>(handlers.size());
        for (final HandlerSpec handler : handlers) {
            patterns.add(handler.filters().stream().map(ReferenceMatcher::compile).toArray(Pattern[]::new));
            for (final String filter : handler.filters()) {
                if (isWildcard(filter)) {
                    wildcardSelectors.merge(initial(filter), 1, Integer::sum);
                } else {
                    exactSelectors.merge(filter, 1, Integer::sum);
                }
            }
        }
    }

    public Scenario scenario() {
        return scenario;
    }

    public double concentration() {
        return concentration;
    }

    public TopicTree tree() {
        return tree;
    }

    public List<HandlerSpec> handlers() {
        return handlers;
    }

    /**
     * The handlers that must be notified for a topic, from the reference matcher
     *
     * @param topic the topic
     * @return the handler ids, in increasing order
     */
    public Set<Integer> matchingHandlers(final String topic) {
        final Set<Integer> result = new LinkedHashSet<>();
        for (int i = 0; i < patterns.size(); i++) {
            if (anyMatches(patterns.get(i), topic)) {
                result.add(handlers.get(i).id());
            }
        }
        return result;
    }

    /**
     * The number of handlers that must be notified for a topic
     *
     * @param topic the topic
     * @return the number of handlers
     */
    public int matchCount(final String topic) {
        int count = 0;
        for (final Pattern[] handlerPatterns : patterns) {
            if (anyMatches(handlerPatterns, topic)) {
                count++;
            }
        }
        return count;
    }

    private static boolean anyMatches(final Pattern[] handlerPatterns, final String topic) {
        for (final Pattern pattern : handlerPatterns) {
            if (pattern.matcher(topic).matches()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The number of selectors that the 1.1.0 bus tests for a topic: those
     * registered for the exact topic, and the wildcard selectors stored under
     * every prefix that the bus visits. This models the implementation on
     * purpose, as an explanatory variable for the measurements; it is not used
     * to check correctness.
     *
     * @param topic the topic
     * @return the number of selectors
     */
    public int visitedSelectors(final String topic) {
        int visited = exactSelectors.getOrDefault(topic, 0);
        String truncated = topic;
        // Same walk as TypedEventBusImpl.findWildcardTasks
        do {
            final int idx = truncated.lastIndexOf('/', truncated.length() - 2);
            truncated = idx > 0 ? truncated.substring(0, idx + 1) : "";
            visited += wildcardSelectors.getOrDefault(truncated, 0);
        } while (truncated.length() > 0);
        return visited;
    }

    private static boolean isWildcard(final String filter) {
        return filter.indexOf('+') >= 0 || filter.indexOf('*') >= 0;
    }

    private static String initial(final String filter) {
        final String withoutMulti = filter.endsWith("*") ? filter.substring(0, filter.length() - 1) : filter;
        final int idx = withoutMulti.indexOf('+');
        return idx < 0 ? withoutMulti : withoutMulti.substring(0, idx);
    }
}
