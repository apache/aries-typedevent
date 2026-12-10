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

import static org.osgi.framework.Constants.SERVICE_ID;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_FILTER;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_HISTORY;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_TOPICS;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.osgi.service.typedevent.TypedEventHandler;
import org.osgi.service.typedevent.UnhandledEventHandler;
import org.osgi.service.typedevent.UntypedEventHandler;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;

/**
 * Fuzz test of event delivery while handlers are added, updated and removed.
 * <p>
 * Handlers are added 100 at a time up to 10,000, then 100 are added and 100
 * removed in each round. Every round publishes a batch of events on fuzzed
 * topics, and every event must reach exactly the handlers whose topic filters
 * and event filter match it, according to a matcher written from the
 * specification. Rounds cycle through three kinds: changes made by another
 * thread while three threads publish, changes made before the batch, and changes
 * made before the batch that add handlers asking for history replay. Each round's
 * batch is larger than the history the bus keeps, so the history replayed to a
 * handler added in the third kind comes from the previous, sequential round, in a
 * known order.
 * <p>
 * System properties: {@code typedevent.fuzz.large=true} runs the long version,
 * {@code typedevent.fuzz.seed=<n>} replays a seed.
 */
public class TypedEventBusFuzzTest {

    private static final int STEP = 100;
    private static final int MAX_HANDLERS = 10_000;
    private static final int UPDATES_PER_ROUND = 20;
    private static final int PUBLISHERS = 3;
    private static final int MAX_COUNT = 9;
    private static final int MAX_REPORTED = 20;
    private static final int ALPHABET_TOPICS = 3600;
    private static final int MIXED_TOPICS = 200;
    // Topics of random tokens only: filters are never derived from them, so only a
    // catch-all filter matches them and their events are often unhandled
    private static final int COLD_TOPICS = 200;
    // Rare enough that some rounds have no live handler with a given catch-all filter
    private static final double CATCH_ALL_PROBABILITY = 0.0005;
    private static final String[] CATCH_ALL_FILTERS = { "*", "+", "+/+", "+/+/+", "+/+/+/+", "+/+/+/+/+", "+/*",
            "+/+/*", "+/+/+/*", "+/+/+/+/*" };
    private static final String[] ALPHABET = { "a", "b", "c", "d", "e", "f" };
    private static final String TOKEN_CHARS = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-$\u00e9\u00df\u00f1";
    private static final String SENTINEL_TOPIC = "fuzz-sentinel/end";
    private static final long SENTINEL_SERVICE_ID = Long.MAX_VALUE - 1;
    // The number of events the bus keeps for history replay (TypedEventMonitorImpl)
    private static final int HISTORY_WINDOW = 1024;
    private static final double HISTORY_PROBABILITY = 0.1;
    private static final int MAX_HISTORY = 100;
    private static final long UNHANDLED_SERVICE_ID = Long.MAX_VALUE;

    private static Level previousLevel;

    /**
     * The sizes of one run
     */
    record Size(int churnRounds, int batch, int seeds) {
    }

    public static class FuzzEvent {
        public int round;
        public int seq;
        public int count;
        public int publisher;
        public String topic;
    }

    @BeforeAll
    public static void quietLogging() {
        // Debug logging of 10,000 registrations would dominate the run time
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        previousLevel = root.getLevel();
        root.setLevel(Level.WARN);
    }

    @AfterAll
    public static void restoreLogging() {
        ((Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME)).setLevel(previousLevel);
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.MINUTES)
    public void testDeliveryUnderHandlerChurn() throws Exception {
        boolean large = Boolean.getBoolean("typedevent.fuzz.large");
        Size size = large ? new Size(100, 4000, 3) : new Size(60, 1100, 1);
        Long fixedSeed = Long.getLong("typedevent.fuzz.seed");
        long firstSeed = fixedSeed != null ? fixedSeed : new Random().nextLong();
        int seeds = fixedSeed != null ? 1 : size.seeds();

        for (int s = 0; s < seeds; s++) {
            long seed = firstSeed + s;
            System.out.println("TypedEventBusFuzzTest: seed " + seed + (large ? " (large)" : ""));
            try {
                new Run(seed, size, true).execute();
            } catch (FuzzFailure failure) {
                if (!failure.concurrent) {
                    throw failure;
                }
                String rerun;
                try {
                    new Run(seed, size, false).execute();
                    rerun = "passes, so the failure needs concurrent changes";
                } catch (FuzzFailure sequential) {
                    rerun = "also fails: " + sequential.getMessage();
                }
                throw new AssertionError(failure.getMessage() + "\nThe same seed with sequential rounds only " + rerun,
                        failure);
            }
        }
    }

    static final class FuzzFailure extends AssertionError {
        private static final long serialVersionUID = 1L;
        final boolean concurrent;

        FuzzFailure(String message, boolean concurrent) {
            super(message);
            this.concurrent = concurrent;
        }
    }

    /**
     * The topics events are published on, and the topics each filter matches
     */
    static final class Universe {
        final String[] topics;
        final String[][] tokens;
        final int sentinel;
        // Filters are derived from the topics before this index
        private final int filterSources;
        private final Map<String, List<Integer>> byFirstToken = new HashMap<>();
        private final Map<String, BitSet> matches = new HashMap<>();

        Universe(Random random) {
            Set<String> set = new LinkedHashSet<>();
            while (set.size() < ALPHABET_TOPICS) {
                set.add(alphabetTopic(random));
            }
            while (set.size() < ALPHABET_TOPICS + MIXED_TOPICS) {
                set.add(mixedTopic(random));
            }
            filterSources = set.size();
            while (set.size() < ALPHABET_TOPICS + MIXED_TOPICS + COLD_TOPICS) {
                set.add(coldTopic(random));
            }
            set.remove(SENTINEL_TOPIC);
            set.add(SENTINEL_TOPIC);
            topics = set.toArray(new String[0]);
            sentinel = topics.length - 1;
            tokens = new String[topics.length][];
            for (int i = 0; i < topics.length; i++) {
                tokens[i] = topics[i].split("/");
                byFirstToken.computeIfAbsent(tokens[i][0], k -> new ArrayList<>()).add(i);
            }
        }

        BitSet matches(String filter) {
            return matches.computeIfAbsent(filter, f -> {
                String[] filterTokens = f.split("/");
                BitSet result = new BitSet(topics.length);
                String first = filterTokens[0];
                if ("+".equals(first) || "*".equals(first)) {
                    for (int i = 0; i < topics.length; i++) {
                        if (filterMatches(filterTokens, tokens[i])) {
                            result.set(i);
                        }
                    }
                } else {
                    for (int i : byFirstToken.getOrDefault(first, List.of())) {
                        if (filterMatches(filterTokens, tokens[i])) {
                            result.set(i);
                        }
                    }
                }
                return result;
            });
        }

        String newFilter(Random random) {
            if (random.nextDouble() < 0.03) {
                // Usually matches no topic, which leaves empty branches in the index
                return mixedTopic(random);
            }
            String[] source = tokens[random.nextInt(filterSources)];
            if (random.nextDouble() < 0.4) {
                return String.join("/", source);
            }
            String[] filter = source.clone();
            for (int i = 0; i < filter.length; i++) {
                if (random.nextDouble() < 0.3) {
                    filter[i] = "+";
                }
            }
            if (random.nextDouble() < 0.4) {
                int cut = 1 + random.nextInt(filter.length);
                filter = Arrays.copyOf(filter, cut + 1);
                filter[cut] = "*";
            }
            boolean literal = false;
            for (String token : filter) {
                literal |= !"+".equals(token) && !"*".equals(token);
            }
            if (!literal) {
                // Catch-all filters come only from CATCH_ALL_FILTERS
                filter[0] = source[0];
            }
            return String.join("/", filter);
        }

        private static String alphabetTopic(Random random) {
            String[] topic = new String[1 + random.nextInt(5)];
            for (int i = 0; i < topic.length; i++) {
                topic[i] = ALPHABET[random.nextInt(ALPHABET.length)];
            }
            return String.join("/", topic);
        }

        private static String coldTopic(Random random) {
            String[] topic = new String[1 + random.nextInt(5)];
            for (int i = 0; i < topic.length; i++) {
                // At least two characters, so never an alphabet token
                topic[i] = randomToken(random, 2);
            }
            return String.join("/", topic);
        }

        private static String randomToken(Random random, int minLength) {
            char[] token = new char[minLength + random.nextInt(9 - minLength)];
            for (int j = 0; j < token.length; j++) {
                token[j] = TOKEN_CHARS.charAt(random.nextInt(TOKEN_CHARS.length()));
            }
            return new String(token);
        }

        private static String mixedTopic(Random random) {
            String[] topic = new String[1 + random.nextInt(5)];
            for (int i = 0; i < topic.length; i++) {
                if (random.nextBoolean()) {
                    topic[i] = ALPHABET[random.nextInt(ALPHABET.length)];
                } else {
                    topic[i] = randomToken(random, 1);
                }
            }
            return String.join("/", topic);
        }
    }

    /**
     * Topic filter matching as the specification defines it: {@code +} matches one
     * token, and a trailing {@code *} matches one or more tokens
     */
    static boolean filterMatches(String[] filter, String[] topic) {
        for (int i = 0; i < filter.length; i++) {
            if ("*".equals(filter[i]) && i == filter.length - 1) {
                return topic.length > i;
            }
            if (i >= topic.length || !("+".equals(filter[i]) || filter[i].equals(topic[i]))) {
                return false;
            }
        }
        return filter.length == topic.length;
    }

    /**
     * The topic filters and event filter of one handler registration
     */
    static final class Registration {
        final String[] filters;
        final int maxCount;
        final BitSet matched;

        Registration(Universe universe, Random random) {
            filters = new String[1 + random.nextInt(10)];
            matched = new BitSet(universe.topics.length);
            for (int i = 0; i < filters.length; i++) {
                filters[i] = universe.newFilter(random);
            }
            if (random.nextDouble() < CATCH_ALL_PROBABILITY) {
                filters[random.nextInt(filters.length)] = CATCH_ALL_FILTERS[random.nextInt(CATCH_ALL_FILTERS.length)];
            }
            for (String filter : filters) {
                matched.or(universe.matches(filter));
            }
            maxCount = random.nextDouble() < 0.15 ? random.nextInt(MAX_COUNT + 1) : -1;
        }

        Map<String, Object> properties(long serviceId) {
            Map<String, Object> properties = new HashMap<>();
            properties.put(TYPED_EVENT_TOPICS, filters.clone());
            properties.put(SERVICE_ID, serviceId);
            if (maxCount >= 0) {
                properties.put(TYPED_EVENT_FILTER, "(count<=" + maxCount + ")");
            }
            return properties;
        }

        boolean accepts(Batch batch, int event) {
            return matched.get(batch.topic[event]) && batch.count[event] <= threshold();
        }

        int threshold() {
            return maxCount < 0 ? MAX_COUNT : maxCount;
        }

        @Override
        public String toString() {
            return Arrays.toString(filters) + (maxCount < 0 ? "" : " with event filter (count<=" + maxCount + ")");
        }
    }

    /**
     * The events a handler received in the current round, in delivery order
     */
    static final class Recorder {
        private final long[] last = new long[PUBLISHERS];
        private int maxRound;
        int[] events = new int[16];
        int[] rounds = new int[16];
        int size;
        String violation;

        Recorder() {
            reset();
        }

        void record(String topic, int round, int seq, int publisher, String eventTopic) {
            // Rounds are published one after the other, and each thread publishes in sequence order
            long order = ((long) round << 32) | seq;
            if (violation == null) {
                if (!topic.equals(eventTopic)) {
                    violation = "event " + seq + " of round " + round + " published on " + eventTopic
                            + " was delivered on " + topic;
                } else if (publisher < 0 || publisher >= PUBLISHERS) {
                    violation = "event " + seq + " has an unknown publisher " + publisher;
                } else if (round < maxRound) {
                    violation = "event " + seq + " of round " + round + " arrived after an event of round " + maxRound;
                } else if (order <= last[publisher]) {
                    violation = "event " + seq + " of round " + round + " from publisher " + publisher
                            + " arrived after event " + (int) last[publisher] + " of round " + (last[publisher] >> 32)
                            + ": a duplicate or out of order";
                }
            }
            if (publisher >= 0 && publisher < PUBLISHERS) {
                last[publisher] = order;
            }
            maxRound = Math.max(maxRound, round);
            if (size == events.length) {
                events = Arrays.copyOf(events, size * 2);
                rounds = Arrays.copyOf(rounds, size * 2);
            }
            rounds[size] = round;
            events[size++] = seq;
        }

        void reset() {
            size = 0;
            maxRound = 0;
            violation = null;
            Arrays.fill(last, -1);
        }
    }

    abstract static class FuzzHandler {
        final long serviceId;
        final Recorder recorder = new Recorder();
        Registration registration;
        // The registration before an update made during a concurrent round
        Registration previous;
        // The number of events replayed when the handler is added, or 0
        int history;
        // Set in the round the handler is added with a history
        boolean replayExpected;

        FuzzHandler(long serviceId, Registration registration) {
            this.serviceId = serviceId;
            this.registration = registration;
        }

        Map<String, Object> properties() {
            Map<String, Object> properties = registration.properties(serviceId);
            if (history > 0) {
                properties.put(TYPED_EVENT_HISTORY, history);
            }
            return properties;
        }

        abstract void add(TypedEventBusImpl bus);

        abstract void update(TypedEventBusImpl bus);

        abstract void remove(TypedEventBusImpl bus);

        @Override
        public String toString() {
            return (this instanceof TypedFuzzHandler ? "typed" : "untyped") + " handler " + serviceId + " "
                    + registration + (history == 0 ? "" : " with history " + history)
                    + (previous == null ? "" : " (before update " + previous + ")");
        }
    }

    static final class TypedFuzzHandler extends FuzzHandler implements TypedEventHandler<FuzzEvent> {

        TypedFuzzHandler(long serviceId, Registration registration) {
            super(serviceId, registration);
        }

        @Override
        public void notify(String topic, FuzzEvent event) {
            recorder.record(topic, event.round, event.seq, event.publisher, event.topic);
        }

        @Override
        void add(TypedEventBusImpl bus) {
            // The event type comes from the generic type, so no bundle is needed
            bus.addTypedEventHandler(null, this, properties());
        }

        @Override
        void update(TypedEventBusImpl bus) {
            bus.updatedTypedEventHandler(null, properties());
        }

        @Override
        void remove(TypedEventBusImpl bus) {
            bus.removeTypedEventHandler(this, properties());
        }
    }

    static final class UntypedFuzzHandler extends FuzzHandler implements UntypedEventHandler {

        UntypedFuzzHandler(long serviceId, Registration registration) {
            super(serviceId, registration);
        }

        @Override
        public void notifyUntyped(String topic, Map<String, Object> event) {
            recorder.record(topic, ((Number) event.get("round")).intValue(), ((Number) event.get("seq")).intValue(),
                    ((Number) event.get("publisher")).intValue(), String.valueOf(event.get("topic")));
        }

        @Override
        void add(TypedEventBusImpl bus) {
            bus.addUntypedEventHandler(this, properties());
        }

        @Override
        void update(TypedEventBusImpl bus) {
            bus.updatedUntypedEventHandler(properties());
        }

        @Override
        void remove(TypedEventBusImpl bus) {
            bus.removeUntypedEventHandler(this, properties());
        }
    }

    static final class UnhandledRecorder implements UnhandledEventHandler {
        final Recorder recorder = new Recorder();

        @Override
        public void notifyUnhandled(String topic, Map<String, Object> event) {
            recorder.record(topic, ((Number) event.get("round")).intValue(), ((Number) event.get("seq")).intValue(),
                    ((Number) event.get("publisher")).intValue(), String.valueOf(event.get("topic")));
        }
    }

    /**
     * The events of one round. The last event is the sentinel, published once all
     * the others have been published.
     */
    static final class Batch {
        final int round;
        final int[] topic;
        final int[] count;
        final int[] publisher;
        final BitSet topics;
        // For each topic, the number of events with a count of at most k
        final int[][] countAtMost;

        Batch(int round, Universe universe, Random random, int events, boolean concurrent) {
            this.round = round;
            topic = new int[events + 1];
            count = new int[events + 1];
            publisher = new int[events + 1];
            topics = new BitSet(universe.topics.length);
            countAtMost = new int[universe.topics.length][];
            for (int i = 0; i <= events; i++) {
                topic[i] = i == events ? universe.sentinel : random.nextInt(universe.sentinel);
                count[i] = i == events ? 0 : random.nextInt(MAX_COUNT + 1);
                publisher[i] = concurrent && i < events ? i % PUBLISHERS : 0;
                topics.set(topic[i]);
                int[] counts = countAtMost[topic[i]];
                if (counts == null) {
                    counts = countAtMost[topic[i]] = new int[MAX_COUNT + 1];
                }
                counts[count[i]]++;
            }
            for (int[] counts : countAtMost) {
                for (int k = 1; counts != null && k < counts.length; k++) {
                    counts[k] += counts[k - 1];
                }
            }
        }

        int size() {
            return topic.length;
        }

        FuzzEvent event(Universe universe, int i) {
            FuzzEvent event = new FuzzEvent();
            event.round = round;
            event.seq = i;
            event.count = count[i];
            event.publisher = publisher[i];
            event.topic = universe.topics[topic[i]];
            return event;
        }
    }

    /**
     * One seed: a universe, a bus and a sequence of rounds
     */
    static final class Run {
        private final long seed;
        private final Size size;
        private final boolean concurrentRounds;
        private final Random random;
        private final Universe universe;
        private final List<FuzzHandler> live = new ArrayList<>();
        private final List<FuzzHandler> removed = new ArrayList<>();
        private final Semaphore sentinelSeen = new Semaphore(0);
        private final UnhandledRecorder unhandled = new UnhandledRecorder();
        private final BitSet scratch = new BitSet();
        private long nextServiceId = 1;
        private TypedEventBusImpl bus;
        private long eventsChecked;
        private long deliveriesChecked;
        private long unhandledChecked;
        private long replayedChecked;
        private Batch previousBatch;

        Run(long seed, Size size, boolean concurrentRounds) {
            this.seed = seed;
            this.size = size;
            this.concurrentRounds = concurrentRounds;
            this.random = new Random(seed);
            this.universe = new Universe(random);
        }

        void execute() throws Exception {
            TypedEventMonitorImpl monitor = new TypedEventMonitorImpl(Collections.emptyMap());
            bus = new TypedEventBusImpl(monitor, Collections.emptyMap());
            bus.start();
            try {
                Map<String, Object> sentinelProperties = new HashMap<>();
                sentinelProperties.put(TYPED_EVENT_TOPICS, SENTINEL_TOPIC);
                sentinelProperties.put(SERVICE_ID, SENTINEL_SERVICE_ID);
                bus.addUntypedEventHandler((topic, event) -> sentinelSeen.release(), sentinelProperties);
                Map<String, Object> unhandledProperties = new HashMap<>();
                unhandledProperties.put(TYPED_EVENT_TOPICS, "*");
                unhandledProperties.put(SERVICE_ID, UNHANDLED_SERVICE_ID);
                bus.addUnhandledEventHandler(unhandled, unhandledProperties);

                int growthRounds = MAX_HANDLERS / STEP;
                for (int round = 0; round < growthRounds + size.churnRounds(); round++) {
                    round(round, concurrentRounds && round % 3 == 0, round >= growthRounds);
                }
                System.out.printf("TypedEventBusFuzzTest: seed %d passed: %d rounds, %d events, %d deliveries checked"
                        + " (%.0f handlers per event), %d unhandled events, %d replayed history events%n", seed,
                        growthRounds + size.churnRounds(), eventsChecked, deliveriesChecked,
                        (double) deliveriesChecked / eventsChecked, unhandledChecked, replayedChecked);
            } finally {
                bus.stop();
                monitor.destroy();
            }
        }

        private void round(int round, boolean concurrent, boolean churn) throws Exception {
            // Plan the changes on this thread, so that a seed always makes the same ones
            // History is only asked for after a sequential round, whose order is known
            boolean historyRound = round % 3 == 2;
            List<FuzzHandler> added = new ArrayList<>();
            for (int i = 0; i < STEP; i++) {
                Registration registration = new Registration(universe, random);
                long id = nextServiceId++;
                FuzzHandler handler = random.nextDouble() < 0.7 ? new TypedFuzzHandler(id, registration)
                        : new UntypedFuzzHandler(id, registration);
                if (historyRound && random.nextDouble() < HISTORY_PROBABILITY) {
                    handler.history = 1 + random.nextInt(MAX_HISTORY);
                    handler.replayExpected = true;
                }
                added.add(handler);
            }
            List<FuzzHandler> removedNow = new ArrayList<>();
            List<FuzzHandler> updated = new ArrayList<>();
            if (churn) {
                List<FuzzHandler> candidates = new ArrayList<>(live);
                Collections.shuffle(candidates, random);
                removedNow.addAll(candidates.subList(0, STEP));
                // The specification defines replay for registration only, so handlers with a history are not updated
                for (int i = STEP; i < candidates.size() && updated.size() < UPDATES_PER_ROUND; i++) {
                    if (candidates.get(i).history == 0) {
                        updated.add(candidates.get(i));
                    }
                }
                for (FuzzHandler handler : updated) {
                    handler.previous = handler.registration;
                    handler.registration = new Registration(universe, random);
                }
            }
            List<Runnable> changes = new ArrayList<>();
            added.forEach(h -> changes.add(() -> h.add(bus)));
            removedNow.forEach(h -> changes.add(() -> h.remove(bus)));
            updated.forEach(h -> changes.add(() -> h.update(bus)));
            Collections.shuffle(changes, random);

            Batch batch = new Batch(round, universe, random, size.batch(), concurrent);

            if (concurrent) {
                publishWhileChanging(batch, changes);
            } else {
                changes.forEach(Runnable::run);
                for (int i = 0; i < batch.size() - 1; i++) {
                    bus.deliver(universe.topics[batch.topic[i]], batch.event(universe, i));
                }
            }
            int last = batch.size() - 1;
            bus.deliver(universe.topics[batch.topic[last]], batch.event(universe, last));
            if (!sentinelSeen.tryAcquire(120, TimeUnit.SECONDS)) {
                throw new FuzzFailure(header(round, concurrent) + ": the batch was not delivered within 120 s", concurrent);
            }

            Set<FuzzHandler> changing = new HashSet<>();
            List<FuzzHandler> exact = new ArrayList<>();
            if (concurrent) {
                changing.addAll(added);
                changing.addAll(removedNow);
                changing.addAll(updated);
                for (FuzzHandler handler : live) {
                    if (!changing.contains(handler)) {
                        exact.add(handler);
                    }
                }
            } else {
                Set<FuzzHandler> gone = new HashSet<>(removedNow);
                for (FuzzHandler handler : live) {
                    if (!gone.contains(handler)) {
                        exact.add(handler);
                    }
                }
                exact.addAll(added);
                removed.addAll(removedNow);
            }

            verify(round, concurrent, batch, exact, changing);
            eventsChecked += batch.size();
            unhandledChecked += unhandled.recorder.size;
            for (FuzzHandler handler : exact) {
                deliveriesChecked += handler.recorder.size;
            }

            // Commit the changes and clear the records for the next round
            Set<FuzzHandler> gone = new HashSet<>(removedNow);
            live.removeIf(gone::contains);
            live.addAll(added);
            if (concurrent) {
                removed.addAll(removedNow);
            }
            for (FuzzHandler handler : live) {
                handler.previous = null;
                handler.recorder.reset();
            }
            for (FuzzHandler handler : removedNow) {
                handler.recorder.reset();
            }
            for (FuzzHandler handler : added) {
                handler.replayExpected = false;
            }
            unhandled.recorder.reset();
            previousBatch = batch;
        }

        private void publishWhileChanging(Batch batch, List<Runnable> changes) throws InterruptedException {
            CountDownLatch start = new CountDownLatch(1);
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            for (int p = 0; p < PUBLISHERS; p++) {
                int publisher = p;
                threads.add(new Thread(() -> {
                    try {
                        start.await();
                        for (int i = publisher; i < batch.size() - 1; i += PUBLISHERS) {
                            bus.deliver(universe.topics[batch.topic[i]], batch.event(universe, i));
                        }
                    } catch (Throwable t) {
                        errors.add(t);
                    }
                }, "fuzz publisher " + p));
            }
            threads.add(new Thread(() -> {
                try {
                    start.await();
                    changes.forEach(Runnable::run);
                } catch (Throwable t) {
                    errors.add(t);
                }
            }, "fuzz registrations"));
            threads.forEach(Thread::start);
            start.countDown();
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(120));
                if (thread.isAlive()) {
                    throw new FuzzFailure("seed " + seed + ": thread " + thread.getName() + " did not finish", true);
                }
            }
            if (!errors.isEmpty()) {
                AssertionError error = new FuzzFailure("seed " + seed + ": a publishing or registering thread failed", true);
                errors.forEach(error::addSuppressed);
                throw error;
            }
        }

        private void verify(int round, boolean concurrent, Batch batch, List<FuzzHandler> exact,
                Set<FuzzHandler> changing) {
            List<String> problems = new ArrayList<>();
            int[] problemCount = new int[1];

            // The highest count an exactly checked handler accepts, per topic
            int[] handledUpTo = new int[universe.topics.length];
            Arrays.fill(handledUpTo, -1);

            for (FuzzHandler handler : exact) {
                checkExact(handler, batch, problems, problemCount);
                scratch.clear();
                scratch.or(handler.registration.matched);
                scratch.and(batch.topics);
                int threshold = handler.registration.threshold();
                for (int t = scratch.nextSetBit(0); t >= 0; t = scratch.nextSetBit(t + 1)) {
                    handledUpTo[t] = Math.max(handledUpTo[t], threshold);
                }
            }

            // Topics that a handler changed during the round may or may not have handled
            BitSet uncertain = new BitSet(universe.topics.length);
            for (FuzzHandler handler : changing) {
                checkSubset(handler, batch, problems, problemCount);
                uncertain.or(handler.registration.matched);
                if (handler.previous != null) {
                    uncertain.or(handler.previous.matched);
                }
            }

            checkUnhandled(batch, handledUpTo, uncertain, problems, problemCount);

            for (FuzzHandler handler : removed) {
                if (handler.recorder.size > 0) {
                    report(problems, problemCount, handler + " was removed in an earlier round but received "
                            + handler.recorder.size + " events, first " + describe(batch, handler.recorder.events[0]));
                }
            }

            if (problemCount[0] > 0) {
                StringBuilder message = new StringBuilder(header(round, concurrent)).append(", ")
                        .append(live.size()).append(" handlers before the round: ").append(problemCount[0])
                        .append(" problems");
                problems.forEach(p -> message.append("\n - ").append(p));
                if (problemCount[0] > problems.size()) {
                    message.append("\n - and ").append(problemCount[0] - problems.size()).append(" more");
                }
                throw new FuzzFailure(message.toString(), concurrent);
            }
        }

        private void checkExact(FuzzHandler handler, Batch batch, List<String> problems, int[] problemCount) {
            Recorder recorder = handler.recorder;
            if (recorder.violation != null) {
                report(problems, problemCount, handler + ": " + recorder.violation);
                return;
            }
            // Events of earlier rounds come first, as the recorder fails otherwise
            int start = 0;
            while (start < recorder.size && recorder.rounds[start] != batch.round) {
                start++;
            }
            if (handler.replayExpected) {
                checkReplay(handler, start, problems, problemCount);
            } else if (start > 0) {
                report(problems, problemCount, handler + " received event " + recorder.events[0] + " of round "
                        + recorder.rounds[0] + " in round " + batch.round);
                return;
            }
            for (int i = start; i < recorder.size; i++) {
                if (!handler.registration.accepts(batch, recorder.events[i])) {
                    report(problems, problemCount,
                            handler + " received " + describe(batch, recorder.events[i]) + ", which it does not match");
                    return;
                }
            }
            scratch.clear();
            scratch.or(handler.registration.matched);
            scratch.and(batch.topics);
            int threshold = handler.registration.threshold();
            long expected = 0;
            for (int t = scratch.nextSetBit(0); t >= 0; t = scratch.nextSetBit(t + 1)) {
                expected += batch.countAtMost[t][threshold];
            }
            if (recorder.size - start != expected) {
                report(problems, problemCount, handler + " received " + (recorder.size - start) + " events, expected "
                        + expected + ": " + firstDifference(handler, batch, start));
            }
        }

        /**
         * The first {@code replayed} events must be the last matching events of the
         * history window, in publication order. The window is the end of the previous
         * round, which was sequential.
         */
        private void checkReplay(FuzzHandler handler, int replayed, List<String> problems, int[] problemCount) {
            List<Integer> expected = new ArrayList<>();
            if (previousBatch != null) {
                for (int event = Math.max(0, previousBatch.size() - HISTORY_WINDOW); event < previousBatch.size(); event++) {
                    if (handler.registration.accepts(previousBatch, event)) {
                        expected.add(event);
                    }
                }
                expected = expected.subList(Math.max(0, expected.size() - handler.history), expected.size());
            }
            Recorder recorder = handler.recorder;
            for (int i = 0; i < Math.max(replayed, expected.size()); i++) {
                boolean same = i < replayed && i < expected.size() && recorder.rounds[i] == previousBatch.round
                        && recorder.events[i] == expected.get(i);
                if (!same) {
                    report(problems, problemCount, handler + " was replayed " + replayed + " history events, expected "
                            + expected.size() + ": at position " + i + " got "
                            + (i < replayed ? "event " + recorder.events[i] + " of round " + recorder.rounds[i] : "nothing")
                            + ", expected "
                            + (i < expected.size() ? describe(previousBatch, expected.get(i)) + " of round "
                                    + previousBatch.round : "nothing"));
                    return;
                }
            }
            replayedChecked += replayed;
        }

        private boolean otherRound(Recorder recorder, Batch batch, String who, List<String> problems,
                int[] problemCount) {
            for (int i = 0; i < recorder.size; i++) {
                if (recorder.rounds[i] != batch.round) {
                    report(problems, problemCount, who + " received event " + recorder.events[i] + " of round "
                            + recorder.rounds[i] + " in round " + batch.round);
                    return true;
                }
            }
            return false;
        }

        private void checkSubset(FuzzHandler handler, Batch batch, List<String> problems, int[] problemCount) {
            Recorder recorder = handler.recorder;
            if (recorder.violation != null) {
                report(problems, problemCount, handler + " (changed during the round): " + recorder.violation);
                return;
            }
            if (otherRound(recorder, batch, handler + " (changed during the round)", problems, problemCount)) {
                return;
            }
            for (int i = 0; i < recorder.size; i++) {
                int event = recorder.events[i];
                boolean allowed = handler.registration.accepts(batch, event)
                        || (handler.previous != null && handler.previous.accepts(batch, event));
                if (!allowed) {
                    report(problems, problemCount, handler + " (changed during the round) received "
                            + describe(batch, event) + ", which it does not match");
                    return;
                }
            }
        }

        private void checkUnhandled(Batch batch, int[] handledUpTo, BitSet uncertain, List<String> problems,
                int[] problemCount) {
            Recorder recorder = unhandled.recorder;
            if (recorder.violation != null) {
                report(problems, problemCount, "unhandled handler: " + recorder.violation);
                return;
            }
            if (otherRound(recorder, batch, "unhandled handler", problems, problemCount)) {
                return;
            }
            int actual = 0;
            for (int i = 0; i < recorder.size; i++) {
                int event = recorder.events[i];
                int t = batch.topic[event];
                if (t == universe.sentinel || batch.count[event] <= handledUpTo[t]) {
                    report(problems, problemCount,
                            "unhandled handler received " + describe(batch, event) + ", which a handler received");
                    return;
                }
                if (!uncertain.get(t)) {
                    actual++;
                }
            }
            int expected = 0;
            String firstMissing = null;
            Set<Integer> received = new HashSet<>();
            for (int i = 0; i < recorder.size; i++) {
                received.add(recorder.events[i]);
            }
            for (int event = 0; event < batch.size() - 1; event++) {
                int t = batch.topic[event];
                if (!uncertain.get(t) && batch.count[event] > handledUpTo[t]) {
                    expected++;
                    if (firstMissing == null && !received.contains(event)) {
                        firstMissing = describe(batch, event);
                    }
                }
            }
            if (actual != expected) {
                report(problems, problemCount, "unhandled handler received " + actual + " events, expected " + expected
                        + (firstMissing == null ? "" : ": missing " + firstMissing));
            }
        }

        private String firstDifference(FuzzHandler handler, Batch batch, int start) {
            Map<Integer, Integer> received = new HashMap<>();
            for (int i = start; i < handler.recorder.size; i++) {
                int event = handler.recorder.events[i];
                received.merge(event, 1, Integer::sum);
            }
            for (int event = 0; event < batch.size(); event++) {
                boolean wanted = handler.registration.accepts(batch, event);
                int got = received.getOrDefault(event, 0);
                if (wanted && got == 0) {
                    return "missing " + describe(batch, event);
                }
                if (!wanted && got > 0 || got > 1) {
                    return "received " + got + " times " + describe(batch, event);
                }
            }
            return "no single event differs";
        }

        private String describe(Batch batch, int event) {
            return "event " + event + " on topic " + universe.topics[batch.topic[event]] + " with count "
                    + batch.count[event];
        }

        private String header(int round, boolean concurrent) {
            return "seed " + seed + ", round " + round + " (" + (concurrent ? "concurrent" : "sequential") + ")";
        }

        private static void report(List<String> problems, int[] problemCount, String problem) {
            if (problemCount[0]++ < MAX_REPORTED) {
                problems.add(problem);
            }
        }
    }
}
