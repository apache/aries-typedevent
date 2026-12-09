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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.aries.typedevent.bus.spi.TypeData;

/**
 * The handlers registered under one topic or wildcard prefix. The map is the
 * source of truth and is changed only on registration; delivery reads an array
 * snapshot, built on first use after a change, so that it neither iterates hash
 * map nodes nor looks up the handler's type data for each event.
 * <p>
 * Access and mutation must be synchronized on the bus lock.
 */
final class HandlerBucket<T> extends HashMap<T, List<EventSelector>> {

    private static final long serialVersionUID = 1L;

    /** One handler of the bucket, with what delivery needs to create its task */
    static final class Entry<T> {
        final T handler;
        final TypeData typeData;
        final EventSelector[] selectors;
        /** True if another bucket also holds this handler, so it may match twice */
        final boolean shared;
        /** True if a selector has no event filter, so every event of the bucket matches */
        final boolean unconditional;

        Entry(T handler, TypeData typeData, EventSelector[] selectors, boolean shared) {
            this.handler = handler;
            this.typeData = typeData;
            this.selectors = selectors;
            this.shared = shared;
            boolean any = false;
            for (EventSelector selector : selectors) {
                any |= !selector.hasFilter();
            }
            this.unconditional = any;
        }

        /**
         * Every selector of a bucket matches the same topics, so once the bucket is
         * found only the event filters remain to be tested
         */
        boolean matchesFilter(EventConverter event) {
            if (unconditional) {
                return true;
            }
            for (int i = 0; i < selectors.length; i++) {
                if (selectors[i].matchesFilter(event)) {
                    return true;
                }
            }
            return false;
        }
    }

    private transient Entry<T>[] snapshot;

    /** See {@link #notifiesAll()} */
    private transient boolean notifiesAll;

    /**
     * Only valid after {@link #entries(Function, Map)}
     *
     * @return true if every event that reaches the bucket goes to all of its
     *         handlers, and none of them can also be reached through another
     *         bucket, so one task can notify them all
     */
    boolean notifiesAll() {
        return notifiesAll;
    }

    /**
     * Discard the snapshot after the handlers or their selectors changed
     */
    void invalidate() {
        snapshot = null;
    }

    /**
     * @param typeData the type data of a handler, or null if it has none
     * @param bucketCounts the number of buckets that hold each handler
     * @return the handlers of the bucket
     */
    @SuppressWarnings("unchecked")
    Entry<T>[] entries(Function<T, TypeData> typeData, Map<Object, Integer> bucketCounts) {
        Entry<T>[] result = snapshot;
        if (result == null) {
            result = new Entry[size()];
            int i = 0;
            for (Map.Entry<T, List<EventSelector>> e : entrySet()) {
                result[i++] = new Entry<>(e.getKey(), typeData.apply(e.getKey()),
                        e.getValue().toArray(new EventSelector[0]),
                        bucketCounts.getOrDefault(e.getKey(), 0) > 1);
            }
            boolean all = result.length > 1;
            for (Entry<T> entry : result) {
                all &= entry.unconditional && !entry.shared;
            }
            notifiesAll = all;
            snapshot = result;
        }
        return result;
    }
}
