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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.osgi.service.typedevent.monitor.RangePolicy;

@ExtendWith(MockitoExtension.class)
public class TypedEventMonitorImplTest {

    private static final String TOPIC_PATTERN_MULTI = "a/*";
    private static final String TOPIC_PATTERN_SINGLE = "a/b/+";
    private static final String TOPIC = "a/b/c";
    TypedEventMonitorImpl monitorImpl;

    @BeforeEach
    public void start() throws ClassNotFoundException {
        Map<String, Object> config = Collections.emptyMap();
        
        monitorImpl = new TypedEventMonitorImpl(config);
    }
    
    @AfterEach
    public void stop() throws Exception {
        monitorImpl.destroy();
    }

    /**
     * Tests that null topics and filters are disallowed
     * 
     * @throws InterruptedException
     */
    @Test
    public void testNullTopicsAndFilters() throws InterruptedException {
    	assertThrows(NullPointerException.class, () -> monitorImpl.configureHistoryStorage(null, RangePolicy.exact(1)));
    	assertThrows(NullPointerException.class, () -> monitorImpl.getConfiguredHistoryStorage(null));
    	assertThrows(NullPointerException.class, () -> monitorImpl.getEffectiveHistoryStorage(null));
    	assertThrows(NullPointerException.class, () -> monitorImpl.removeHistoryStorage(null));
    	assertThrows(NullPointerException.class, () -> monitorImpl.topicFilterMatches(null));
    	assertThrows(NullPointerException.class, () -> monitorImpl.topicFilterMatches(null, TOPIC_PATTERN_MULTI));
    	assertThrows(NullPointerException.class, () -> monitorImpl.topicFilterMatches(TOPIC, null));
    }

    /**
     * Tests that illegal topics and filters are disallowed
     * 
     * @throws InterruptedException
     */
    @Test
    public void testIllegalTopicsAndFilters() throws InterruptedException {
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.configureHistoryStorage("//", RangePolicy.exact(1)));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.getConfiguredHistoryStorage("//"));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.getEffectiveHistoryStorage("//"));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.removeHistoryStorage("//"));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.topicFilterMatches("//"));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.topicFilterMatches("//", TOPIC_PATTERN_MULTI));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.topicFilterMatches(TOPIC, "//"));
    	assertThrows(IllegalArgumentException.class, () -> monitorImpl.configureHistoryStorage("+", RangePolicy.exact(1)));
    }
    
    /**
     * Tests that history configuration works for topics
     * 
     * @throws InterruptedException
     */
    @Test
    public void testConfigureHistoryStorage() throws InterruptedException {
        checkRangeConfiguration(RangePolicy.unlimited());
        checkRangeConfiguration(RangePolicy.atLeast(0));
        checkRangeConfiguration(RangePolicy.range(0,Integer.MAX_VALUE));
        checkRangeConfiguration(RangePolicy.atLeast(10));
        checkRangeConfiguration(RangePolicy.range(1,Integer.MAX_VALUE));
    }
    
    /**
     * Tests that history configuration works for wildcard topics
     * 
     * @throws InterruptedException
     */
    @Test
    public void testConfigureHistoryStorageWildcards() throws InterruptedException {
    	// Multi-level
    	checkRangeConfiguration(TOPIC_PATTERN_MULTI, TOPIC, RangePolicy.unlimited());
    	checkRangeConfiguration(TOPIC_PATTERN_MULTI, TOPIC, RangePolicy.atMost(10));
    	// Not permitted 
    	assertThrows(IllegalArgumentException.class, 
    			() -> checkRangeConfiguration(TOPIC_PATTERN_MULTI, TOPIC, RangePolicy.atLeast(10)));
    	// Not permitted 
    	assertThrows(IllegalArgumentException.class, 
    			() -> checkRangeConfiguration(TOPIC_PATTERN_MULTI, TOPIC, RangePolicy.range(1,Integer.MAX_VALUE)));

    	// Single-level
    	checkRangeConfiguration(TOPIC_PATTERN_SINGLE, TOPIC, RangePolicy.unlimited());
    	checkRangeConfiguration(TOPIC_PATTERN_SINGLE, TOPIC, RangePolicy.atMost(10));
    	// Not permitted 
    	assertThrows(IllegalArgumentException.class, 
    			() -> checkRangeConfiguration(TOPIC_PATTERN_SINGLE, TOPIC, RangePolicy.atLeast(10)));
    	// Not permitted 
    	assertThrows(IllegalArgumentException.class, 
    			() -> checkRangeConfiguration(TOPIC_PATTERN_SINGLE, TOPIC, RangePolicy.range(1,Integer.MAX_VALUE)));
    }

    /**
     * Tests that widening a wildcard history policy, which discards the restricted
     * histories of the topics it covers, does not fail while doing so
     * 
     * @throws InterruptedException
     */
    @Test
    public void testWildcardReconfigurationDiscardsRestrictedHistories() throws InterruptedException {
        monitorImpl.configureHistoryStorage("*", RangePolicy.atMost(1));

        monitorImpl.event("a/b", Collections.<String, Object>singletonMap("key", "1"));
        monitorImpl.event("c/d", Collections.<String, Object>singletonMap("key", "2"));

        monitorImpl.configureHistoryStorage("*", RangePolicy.unlimited());
        assertEquals(RangePolicy.unlimited(), monitorImpl.getConfiguredHistoryStorage("*"));
    }

    /**
     * Removing a history configuration mutates shared state, so it must wait for
     * readers to finish rather than running alongside them.
     */
    @Test
    public void testRemoveHistoryStorageExcludesReaders() throws Exception {
        monitorImpl.configureHistoryStorage(TOPIC, RangePolicy.exact(1));

        Field field = TypedEventMonitorImpl.class.getDeclaredField("lock");
        field.setAccessible(true);
        ReadWriteLock lock = (ReadWriteLock) field.get(monitorImpl);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> removal;
            lock.readLock().lock();
            try {
                removal = executor.submit(() -> monitorImpl.removeHistoryStorage(TOPIC));

                assertThrows(TimeoutException.class, () -> removal.get(250, TimeUnit.MILLISECONDS));
                assertNotNull(monitorImpl.getConfiguredHistoryStorage(TOPIC));
            } finally {
                lock.readLock().unlock();
            }
            removal.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
        assertNull(monitorImpl.getConfiguredHistoryStorage(TOPIC));
    }

    private List<String> historyTopics() {
        return monitorImpl.copyOfHistory(st -> st.map(me -> me.topic).collect(Collectors.toList()));
    }

    /**
     * An event that was retained because of a topic's history configuration must be
     * evicted like any other once that configuration is removed
     */
    @Test
    public void testRemovingExactHistoryConfigurationReleasesRetainedEvents() throws Exception {
        monitorImpl.configureHistoryStorage(TOPIC, RangePolicy.exact(1));
        monitorImpl.event(TOPIC, new HashMap<>());

        monitorImpl.removeHistoryStorage(TOPIC);
        assertNull(monitorImpl.getConfiguredHistoryStorage(TOPIC));

        int max = monitorImpl.getMaximumEventStorage();
        for (int i = 0; i < max + 10; i++) {
            monitorImpl.event("other/topic", new HashMap<>());
        }

        List<String> topics = historyTopics();
        assertEquals(max, topics.size());
        assertFalse(topics.contains(TOPIC), "The event for the unconfigured topic is older than the whole history");
    }

    @Test
    public void testRemovingWildcardHistoryConfigurationReleasesRetainedEvents() throws Exception {
        monitorImpl.configureHistoryStorage(TOPIC_PATTERN_MULTI, RangePolicy.atMost(1));
        monitorImpl.event(TOPIC, new HashMap<>());
        monitorImpl.event(TOPIC, new HashMap<>());
        assertEquals(1, historyTopics().stream().filter(TOPIC::equals).count());

        monitorImpl.removeHistoryStorage(TOPIC_PATTERN_MULTI);

        // The default policy for every topic applies again
        for (int i = 0; i < 3; i++) {
            monitorImpl.event(TOPIC, new HashMap<>());
        }
        assertEquals(4, historyTopics().stream().filter(TOPIC::equals).count());

        int max = monitorImpl.getMaximumEventStorage();
        for (int i = 0; i < max; i++) {
            monitorImpl.event("other/topic", new HashMap<>());
        }
        assertFalse(historyTopics().contains(TOPIC));
    }

    @Test
    public void testTooBig() {
    	int total = monitorImpl.getMaximumEventStorage();
    	assertThrows(IllegalStateException.class, 
    			() -> monitorImpl.configureHistoryStorage(TOPIC, RangePolicy.atLeast(total + 1)));

    	RangePolicy half = RangePolicy.atLeast(total / 2);
    	monitorImpl.configureHistoryStorage("a", half);
    	monitorImpl.configureHistoryStorage("a/b", half);
    	
    	assertThrows(IllegalStateException.class, 
    			() -> monitorImpl.configureHistoryStorage(TOPIC, half));
    }

    private void checkRangeConfiguration(final RangePolicy policy) {
    	checkRangeConfiguration(TOPIC, TOPIC, policy);
    }

    private void checkRangeConfiguration(String configTopic, String testTopic, final RangePolicy policy) {
        monitorImpl.configureHistoryStorage(configTopic, policy);
        RangePolicy configured = monitorImpl.getConfiguredHistoryStorage(testTopic);
        if(configTopic.equals(testTopic)) {
            assertEquals(policy.getMinimum(), configured.getMinimum());
            assertEquals(policy.getMaximum(), configured.getMaximum());
        } else {
        	assertNull(configured);
        }
        RangePolicy effective = monitorImpl.getEffectiveHistoryStorage(testTopic);
        assertEquals(policy.getMinimum(), effective.getMinimum());
        assertEquals(policy.getMaximum(), effective.getMaximum());
    }

}
