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
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_TOPICS;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;

import org.apache.aries.typedevent.perf.workload.CountingHandler;
import org.apache.aries.typedevent.perf.workload.CountingUnhandledHandler;
import org.apache.aries.typedevent.perf.workload.HandlerSpec;
import org.apache.aries.typedevent.perf.workload.Population;
import org.apache.aries.typedevent.perf.workload.SmallEvent;

/**
 * A bus with the handlers of a population registered directly, as
 * TypedEventBusImpl's own unit tests do, and with no delivery thread.
 * <p>
 * Lives in the bus package to reach the package-private registration methods
 * and the delivery queue.
 */
public final class BusHarness implements AutoCloseable {

    private static final long UNHANDLED_SERVICE_ID = Long.MAX_VALUE;

    private final TypedEventMonitorImpl monitor;
    private final TypedEventBusImpl bus;
    private final BlockingQueue<EventTask> queue;
    private final List<CountingHandler> handlers;
    private final CountingUnhandledHandler unhandled;
    private Thread drainer;
    // Written by the delivery thread only
    private final java.util.concurrent.atomic.AtomicLong delivered = new java.util.concurrent.atomic.AtomicLong();

    public BusHarness(final Population population) {
        // The production default, which also records history on the delivery thread
        final Map<String, Object> config = Collections.emptyMap();
        monitor = new TypedEventMonitorImpl(config);
        bus = new TypedEventBusImpl(monitor, config);
        queue = queueOf(bus);
        handlers = new ArrayList<>(population.handlers().size());
        for (final HandlerSpec spec : population.handlers()) {
            final CountingHandler handler = new CountingHandler(spec.id());
            final Map<String, Object> properties = new HashMap<>();
            properties.put(SERVICE_ID, Long.valueOf(spec.id() + 1L));
            properties.put(TYPED_EVENT_TOPICS, spec.filters());
            if (spec.eventFilter()) {
                properties.put(TYPED_EVENT_FILTER, HandlerSpec.EVENT_FILTER);
            }
            // No bundle is needed when the event type comes from the handler's generic type
            bus.addTypedEventHandler(null, handler, properties);
            handlers.add(handler);
        }
        if (population.scenario().unhandled()) {
            unhandled = new CountingUnhandledHandler();
            final Map<String, Object> properties = new HashMap<>();
            properties.put(SERVICE_ID, Long.valueOf(UNHANDLED_SERVICE_ID));
            bus.addUnhandledEventHandler(unhandled, properties);
        } else {
            unhandled = null;
        }
    }

    @SuppressWarnings("unchecked")
    private static BlockingQueue<EventTask> queueOf(final TypedEventBusImpl bus) {
        try {
            final Field field = TypedEventBusImpl.class.getDeclaredField("queue");
            field.setAccessible(true);
            return (BlockingQueue<EventTask>) field.get(bus);
        } catch (ReflectiveOperationException e) {
            throw new HarnessVerificationException("The bus has no delivery queue field: the harness needs updating", e);
        }
    }

    /**
     * Publish an event, as an event source does
     *
     * @param topic the topic
     * @param event the event
     */
    public void deliver(final String topic, final Object event) {
        bus.deliver(topic, event);
    }

    /**
     * Check that the bus notifies exactly the handlers that the reference
     * matcher expects, each once, and the unhandled handler only when no other
     * handler matches. Must be called before {@link #startDraining()}.
     *
     * @param topics     the topics to check
     * @param population the population that the harness was built from
     */
    public void verify(final Collection<String> topics, final Population population) {
        if (drainer != null) {
            throw new HarnessVerificationException("Verification must happen before draining starts");
        }
        int index = 0;
        for (final String topic : topics) {
            handlers.forEach(CountingHandler::reset);
            if (unhandled != null) {
                unhandled.reset();
            }
            bus.deliver(topic, SmallEvent.of(index++));
            final EventTask task = queue.poll();
            if (task == null || !queue.isEmpty()) {
                throw new HarnessVerificationException("Expected one queued batch for topic " + topic);
            }
            task.notifyListener();

            final Set<Integer> expected = population.matchingHandlers(topic);
            for (final CountingHandler handler : handlers) {
                final int wanted = expected.contains(handler.id()) ? 1 : 0;
                if (handler.notifications() != wanted) {
                    throw new HarnessVerificationException(String.format(
                            "Handler %d with filters %s was notified %d times for topic %s, expected %d",
                            handler.id(), population.handlers().get(handler.id()).filters(),
                            handler.notifications(), topic, wanted));
                }
            }
            if (unhandled != null) {
                final int wanted = expected.isEmpty() ? 1 : 0;
                if (unhandled.notifications() != wanted) {
                    throw new HarnessVerificationException(String.format(
                            "The unhandled handler was notified %d times for topic %s, expected %d",
                            unhandled.notifications(), topic, wanted));
                }
            }
        }
    }

    /**
     * Discard every queued batch on a background thread, so that only the
     * publisher side of delivery is measured and the queue stays small.
     * <p>
     * The thread spins rather than blocks: a blocked consumer makes every
     * publish pay for waking it, which is a delivery thread cost, not an
     * identification cost. It occupies one core.
     */
    public void startDraining() {
        drainer = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                if (queue.poll() == null) {
                    Thread.onSpinWait();
                }
            }
        }, "typedevent-perf queue drainer");
        drainer.setDaemon(true);
        drainer.start();
    }

    /**
     * Delivers an event and runs its queued batch on the calling thread, so that one
     * operation costs the work of both the publisher and the delivery thread
     *
     * @param topic the event topic
     * @param event the event
     */
    public void deliverAndNotify(final String topic, final Object event) {
        bus.deliver(topic, event);
        final EventTask task = queue.poll();
        if (task != null) {
            task.notifyListener();
        }
    }

    /**
     * Starts a thread that runs the queued batches, as the bus delivery thread does,
     * and counts them
     */
    public void startDelivering() {
        drainer = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                final EventTask task = queue.poll();
                if (task == null) {
                    Thread.onSpinWait();
                } else {
                    task.notifyListener();
                    delivered.lazySet(delivered.get() + 1);
                }
            }
        }, "typedevent-perf delivery");
        drainer.setDaemon(true);
        drainer.start();
    }

    /**
     * @return the number of batches run by the delivery thread
     */
    public long delivered() {
        return delivered.get();
    }

    @Override
    public void close() {
        if (drainer != null) {
            drainer.interrupt();
            try {
                drainer.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        queue.clear();
        monitor.destroy();
    }
}
