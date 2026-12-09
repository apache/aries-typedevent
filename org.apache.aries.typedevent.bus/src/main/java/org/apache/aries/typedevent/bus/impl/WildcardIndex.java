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

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The buckets of wildcard selectors, keyed by the literal prefix before the
 * first wildcard. A selector without a trailing multi-level wildcard only
 * matches topics with the same number of tokens, so it is also keyed by that
 * number: an event never visits the fixed-length buckets of other lengths.
 * <p>
 * Access and mutation must be synchronized on the bus lock.
 */
final class WildcardIndex<T> {

    /** Selectors ending with a multi-level wildcard, by prefix */
    private final Map<String, HandlerBucket<T>> byPrefix = new HashMap<>();

    /** Fixed-length selectors, by token count, then by prefix */
    private final Map<Integer, Map<String, HandlerBucket<T>>> byLength = new HashMap<>();

    /**
     * @param selector a wildcard selector
     * @return the bucket for the selector, created if needed
     */
    HandlerBucket<T> bucket(EventSelector selector) {
        return mapFor(selector, true).computeIfAbsent(selector.getInitial(), k -> new HandlerBucket<>());
    }

    /**
     * @param selector a wildcard selector
     * @return the bucket for the selector, or null if there is none
     */
    HandlerBucket<T> existing(EventSelector selector) {
        return mapFor(selector, false).get(selector.getInitial());
    }

    /**
     * Remove the bucket of the selector if it holds no handler
     *
     * @param selector a wildcard selector
     */
    void removeIfEmpty(EventSelector selector) {
        Map<String, HandlerBucket<T>> map = mapFor(selector, false);
        HandlerBucket<T> bucket = map.get(selector.getInitial());
        if (bucket != null && bucket.isEmpty()) {
            map.remove(selector.getInitial());
            if (map.isEmpty() && selector.fixedTokenCount() > 0) {
                byLength.remove(selector.fixedTokenCount());
            }
        }
    }

    /**
     * @param tokens the number of tokens of a topic
     * @return the fixed-length buckets for topics of that length, by prefix
     */
    Map<String, HandlerBucket<T>> forLength(int tokens) {
        return byLength.getOrDefault(tokens, Collections.emptyMap());
    }

    /**
     * @param prefix a literal prefix
     * @return the multi-level bucket of the prefix, or null
     */
    HandlerBucket<T> multiLevel(String prefix) {
        return byPrefix.get(prefix);
    }

    void forEachBucket(Consumer<HandlerBucket<T>> action) {
        byPrefix.values().forEach(action);
        byLength.values().forEach(m -> m.values().forEach(action));
    }

    private Map<String, HandlerBucket<T>> mapFor(EventSelector selector, boolean create) {
        int tokens = selector.fixedTokenCount();
        if (tokens < 0) {
            return byPrefix;
        }
        return create ? byLength.computeIfAbsent(tokens, k -> new HashMap<>())
                : byLength.getOrDefault(tokens, Collections.emptyMap());
    }
}
